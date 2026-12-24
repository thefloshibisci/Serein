"""Autonomous background recovery through the normal host and durable queue."""
import asyncio
import json
from types import SimpleNamespace

import pytest

from serein import lifecycle, model_jobs, work_tasks
from serein.core.store import Store, encode
from test_public_features import settings


def test_lifespan_restarts_a_failed_job_without_a_request(settings, monkeypatch):
    started = []
    finished = asyncio.Event()
    sleep = asyncio.sleep

    async def job():
        started.append(True)
        if len(started) == 1:
            raise OSError('temporary synthetic disk failure')
        finished.set()
        await asyncio.Future()

    async def skip_wait(_delay):
        await sleep(0)

    monkeypatch.setattr(asyncio, 'sleep', skip_wait)
    app = SimpleNamespace(settings=SimpleNamespace(writable=False, database=settings.database),
                          contributions=SimpleNamespace(jobs={'synthetic': job}))

    async def check():
        async with lifecycle.lifespan(app):
            await asyncio.wait_for(finished.wait(), .2)
        assert len(started) == 2

    asyncio.run(check())


def test_expired_import_finishes_without_status_get_or_another_enqueue(settings, monkeypatch):
    from test_import_batches import upload
    from serein.imports import list_imports
    upload_id = upload(settings, 30)['id']
    task = work_tasks.enqueue(settings.database, 'import:' + upload_id)
    task.update(status='running', lease_until=0)
    with Store(settings.database) as store:
        store.conn.execute('UPDATE background_state SET value_json=? WHERE name=?',
                           (encode(task), 'work:' + task['id']))
    queued, = work_tasks.poll_work(settings.database)
    asyncio.run(work_tasks.execute(settings.database, queued['id'],
        lambda: work_tasks.work(settings, queued['id'], queued['arguments']), queued_id=queued['run_id']))
    assert list_imports(settings.database)[0]['inserted'] == 30
    assert work_tasks.status(settings.database, task['id'])['status'] == 'completed'


def test_expired_file_resumes_before_its_queued_successor(settings):
    task = work_tasks.enqueue(settings.database, 'pipeline', {'upload_id': 'first'})
    work_tasks.enqueue(settings.database, 'pipeline', {'upload_id': 'second'})
    with Store(settings.database) as store:
        task = json.loads(store.conn.execute("SELECT value_json FROM background_state WHERE name='work:pipeline'").fetchone()[0])
        task.update(status='running', lease_until=0)
        store.conn.execute("UPDATE background_state SET value_json=? WHERE name='work:pipeline'", (encode(task),))
    queued, = work_tasks.poll_work(settings.database)
    assert queued['arguments']['upload_id'] == 'first'
    async def finish():
        return {'status':'processed'}
    asyncio.run(work_tasks.execute(settings.database, 'pipeline', finish, queued_id=queued['run_id']))
    next_task, = work_tasks.poll_work(settings.database)
    assert next_task['arguments']['upload_id'] == 'second'


def test_startup_tick_cannot_displace_a_crashed_file_before_the_first_poll(settings):
    task=work_tasks.enqueue(settings.database,'pipeline',{'upload_id':'crashed'})
    task.update(status='running',lease_until=0)
    with Store(settings.database) as store:
        store.conn.execute("UPDATE background_state SET value_json=? WHERE name='work:pipeline'",(encode(task),))
    async def scheduled():
        return {'status':'current'}
    asyncio.run(work_tasks.execute(settings.database,'pipeline',scheduled,scheduled=True))
    retry,=work_tasks.poll_work(settings.database)
    assert retry['arguments']['upload_id']=='crashed'
    assert retry['run_id']!=task['run_id']


def test_new_file_before_recovery_poll_keeps_the_interrupted_upload(settings):
    first=work_tasks.enqueue(settings.database,'pipeline',{'upload_id':'first'})
    first.update(status='running',lease_until=0)
    with Store(settings.database) as store:
        store.conn.execute("UPDATE background_state SET value_json=? WHERE name='work:pipeline'",(encode(first),))
    work_tasks.enqueue(settings.database,'pipeline',{'upload_id':'second'})
    retry,=work_tasks.poll_work(settings.database)
    assert retry['arguments']['upload_id']=='first'
    assert [item['upload_id'] for item in retry['file_queue']]==['second']


def test_pause_during_exception_remains_paused_even_after_recovery(settings):
    task=work_tasks.enqueue(settings.database,'pipeline',{'upload_id':'first'})
    async def paused_failure():
        work_tasks.pause(settings.database,'pipeline')
        raise TimeoutError('synthetic timeout')
    with pytest.raises(TimeoutError):
        asyncio.run(work_tasks.execute(settings.database,'pipeline',paused_failure,queued_id=task['run_id']))
    assert work_tasks.poll_work(settings.database)==[]
    assert work_tasks.status(settings.database,'pipeline')['status']=='paused'


def test_failed_file_keeps_retry_and_processes_next_file(settings, monkeypatch):
    from serein.background_retry import retry_delay
    task = work_tasks.enqueue(settings.database, 'pipeline', {'upload_id': 'first'})
    work_tasks.enqueue(settings.database, 'pipeline', {'upload_id': 'second'})
    async def fail():
        raise TimeoutError('synthetic provider timeout')
    with pytest.raises(TimeoutError):
        asyncio.run(work_tasks.execute(settings.database, 'pipeline', fail, queued_id=task['run_id']))
    next_task, = work_tasks.poll_work(settings.database)
    assert next_task['arguments']['upload_id'] == 'second'
    assert next_task.get('next_attempt_at', 0) <= work_tasks.time.time()
    async def finish():
        return {'status':'processed'}
    asyncio.run(work_tasks.execute(settings.database, 'pipeline', finish, queued_id=next_task['run_id']))
    retry, = work_tasks.poll_work(settings.database)
    assert retry['arguments']['upload_id'] == 'first'
    assert retry['next_attempt_at'] > work_tasks.time.time()
    assert retry['retry_count'] == 1


def test_new_file_runs_while_an_earlier_file_waits_for_retry(settings, monkeypatch):
    from serein.background_retry import retry_delay
    task = work_tasks.enqueue(settings.database, 'pipeline', {'upload_id': 'first'})
    async def fail():
        raise TimeoutError('synthetic provider timeout')
    with pytest.raises(TimeoutError):
        asyncio.run(work_tasks.execute(settings.database, 'pipeline', fail, queued_id=task['run_id']))
    work_tasks.enqueue(settings.database, 'pipeline', {'upload_id': 'second'})
    next_task, = work_tasks.poll_work(settings.database)
    assert next_task['arguments']['upload_id'] == 'second'
    assert next_task.get('next_attempt_at', 0) <= work_tasks.time.time()


def test_scene_failure_retries_after_backoff_across_worker_restarts(settings, monkeypatch):
    from serein.compat import jobs
    clock = [1000.0]
    monkeypatch.setattr(jobs, 'time', SimpleNamespace(time=lambda:clock[0]))
    with Store(settings.database) as store:
        store.create('scene-unattended','scene','Synthetic','The window is open.')
    attempts = []
    async def changed(*args):
        return {'normal_relink_required':True}
    async def link(*args):
        attempts.append(True)
        if len(attempts)==1:
            raise TimeoutError('synthetic timeout')
        return {'status':'no_edges'}
    def worker():
        return SimpleNamespace(enabled=True,auto_enabled=True,
                               handle_scene_content_changed=changed,link_scene=link)
    assert asyncio.run(jobs.update_scene_jobs(settings,worker()))['failed']==1
    asyncio.run(jobs.update_scene_jobs(settings,worker()))
    assert len(attempts)==1
    clock[0] += 61
    asyncio.run(jobs.update_scene_jobs(settings,worker()))
    assert len(attempts)==2
    assert jobs.scene_job_failures(settings)==[]
    with Store(settings.database,read_only=True) as store:
        assert store.conn.execute('SELECT count(*) FROM scene_jobs').fetchone()[0]==0


def test_event_scheduler_starts_without_a_model_assignment(settings, monkeypatch):
    from serein.extensions import pipeline
    seen = asyncio.Event()
    async def tick(database):
        seen.set()
        await asyncio.Future()
    monkeypatch.setattr(pipeline,'scheduled_advance',tick)
    app = SimpleNamespace(settings=settings,enabled_extensions={'narrative_revision'})
    async def check():
        task=asyncio.create_task(model_jobs.run(app))
        try:
            await asyncio.wait_for(seen.wait(),.2)
        finally:
            task.cancel()
            await asyncio.gather(task,return_exceptions=True)
    asyncio.run(check())


def test_complete_has_a_total_deadline_for_a_slow_response(monkeypatch):
    import httpx
    from serein import model_runtime
    class SlowClient:
        def __init__(self,**kwargs):pass
        async def __aenter__(self):return self
        async def __aexit__(self,*args):pass
        async def post(self,*args,**kwargs):
            await asyncio.Event().wait()
    monkeypatch.setattr(httpx,'AsyncClient',SlowClient)
    async def check():
        task=asyncio.create_task(model_runtime.complete(
            {'model':'synthetic','base_url':'https://example.invalid','request_timeout_seconds':.01},
            {'messages':[]}))
        done,_=await asyncio.wait({task},timeout=.1)
        if not done:
            task.cancel()
            await asyncio.gather(task,return_exceptions=True)
        assert done, 'A slow response kept its worker alive beyond the request deadline'
        with pytest.raises(TimeoutError):
            await task
    asyncio.run(check())


def test_long_import_does_not_block_an_independent_queued_import(settings, monkeypatch):
    import threading
    from serein import imports
    from test_import_batches import upload
    first_id=upload(settings,1)['id']
    second_id=upload(settings,2)['id']
    first_started=threading.Event()
    release=threading.Event()
    second_done=threading.Event()
    original=imports.advance_import
    def disk_batch(local_settings, identifier, **options):
        if identifier==first_id:
            first_started.set()
            assert release.wait(5)
        result=original(local_settings,identifier,**options)
        if identifier==second_id:
            second_done.set()
        return result
    monkeypatch.setattr(imports,'advance_import',disk_batch)
    work_tasks.enqueue(settings.database,'import:'+first_id)
    work_tasks.enqueue(settings.database,'import:'+second_id)
    async def check():
        worker=asyncio.create_task(work_tasks.run(settings))
        try:
            assert await asyncio.to_thread(first_started.wait,2)
            assert await asyncio.to_thread(second_done.wait,2), 'The first import blocked an independent queued import'
        finally:
            release.set()
            worker.cancel()
            await asyncio.gather(worker,return_exceptions=True)
    asyncio.run(check())


def test_scheduled_work_preserves_an_explicit_pause(settings):
    work_tasks.enqueue(settings.database,'pipeline')
    work_tasks.pause(settings.database,'pipeline')
    async def should_not_run():
        raise AssertionError('A scheduled tick consumed the user pause')
    result=asyncio.run(work_tasks.execute(settings.database,'pipeline',should_not_run,scheduled=True))
    assert result['status']=='paused'
    assert work_tasks.status(settings.database,'pipeline')['status']=='paused'


def test_one_automatically_paused_batch_does_not_pause_later_ticks(settings):
    async def paused():
        return {'status':'paused','job_id':'first'}
    async def later():
        return {'status':'processed','events':1}
    asyncio.run(work_tasks.execute(settings.database,'pipeline',paused,scheduled=True))
    result=asyncio.run(work_tasks.execute(settings.database,'pipeline',later,scheduled=True))
    assert result['events']==1


def test_late_router_cannot_publish_over_a_reassigned_lease(settings):
    from test_public_features import ingest, output_for
    from serein.extensions import pipeline
    db=settings.database
    ingest(settings)
    claimed=[]
    async def provider(role,request):
        assert role=='track_router'
        with Store(db) as store:
            store.conn.execute("""UPDATE background_state SET value_json=json_set(value_json,'$.lease_until',0)
                                  WHERE name='work:pipeline'""")
        claimed.extend(work_tasks.poll_work(db))
        return output_for(role,request)
    with pytest.raises(asyncio.CancelledError):
        asyncio.run(pipeline.advance(db,include_recent=True,runner=provider))
    with Store(db,read_only=True) as store:
        assert store.conn.execute('SELECT count(*) FROM pipeline_jobs WHERE output_json IS NOT NULL').fetchone()[0]==0
        assert store.conn.execute('SELECT count(*) FROM pipeline_attempts').fetchone()[0]==0
    assert work_tasks.poll_work(db)==claimed
    assert len(claimed)==1


def test_live_heartbeat_cannot_renew_an_idle_operation_forever(settings,monkeypatch):
    monkeypatch.setattr(work_tasks,'STALL_SECONDS',.25)
    monkeypatch.setattr(work_tasks,'HEARTBEAT_SECONDS',.02)
    first=work_tasks.enqueue(settings.database,'pipeline',{'upload_id':'slow'})
    work_tasks.enqueue(settings.database,'pipeline',{'upload_id':'ready'})
    async def stalled():
        await asyncio.Future()
    async def check():
        task=asyncio.create_task(work_tasks.execute(settings.database,'pipeline',stalled,queued_id=first['run_id']))
        done,_=await asyncio.wait({task},timeout=2)
        if not done:
            task.cancel()
            await asyncio.gather(task,return_exceptions=True)
        assert done
        with pytest.raises(TimeoutError):await task
    asyncio.run(check())
    ready,=work_tasks.poll_work(settings.database)
    assert ready['arguments']['upload_id']=='ready'
    assert ready['file_queue'][0]['upload_id']=='slow'
    assert ready['file_queue'][0]['_not_before']>work_tasks.time.time()


def test_shutdown_during_legacy_migration_is_not_a_user_pause(settings,monkeypatch):
    import threading
    from serein.legacy_migration import web,workflow
    started=threading.Event()
    stopped=threading.Event()
    def migrate(settings,identifier):
        started.set()
        assert work_tasks.SHUTDOWN.get().wait(5)
        try:workflow.checkpoint('tagging',2,5)
        except workflow.MigrationPaused:
            stopped.set()
            return {'status':'paused'}
        raise AssertionError('active migration missed shutdown signal')
    monkeypatch.setattr(web,'run',migrate)
    first=work_tasks.enqueue(settings.database,'legacy:example')
    async def check():
        task=asyncio.create_task(work_tasks.execute(settings.database,first['id'],
            lambda:work_tasks.work(settings,first['id'],{}),queued_id=first['run_id']))
        assert await asyncio.to_thread(started.wait,3)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):await task
    asyncio.run(check())
    assert stopped.is_set()
    resumed,=work_tasks.poll_work(settings.database)
    assert resumed['id']==first['id'] and not resumed.get('stop_requested')
    assert resumed['run_id']!=first['run_id']


def test_unprepared_vectors_do_not_stop_dream_generation(settings,monkeypatch):
    from serein.compat import jobs
    from serein.configured_models import EmbeddingPreparationRequired
    background=jobs.BackgroundJobs(settings,features={'dreams'})
    called=[]
    def unprepared(*args):raise EmbeddingPreparationRequired()
    async def due(materials,vectors):
        called.append(vectors)
        raise asyncio.CancelledError
    async def stop(*args):raise asyncio.CancelledError
    times=iter([0,0,31])
    monkeypatch.setattr(jobs,'time',SimpleNamespace(monotonic=lambda:next(times)))
    monkeypatch.setattr(jobs,'DreamVectors',unprepared)
    monkeypatch.setattr(background.dreams,'run_due',due)
    monkeypatch.setattr(jobs.asyncio,'sleep',stop)
    with pytest.raises(asyncio.CancelledError):
        asyncio.run(background.run())
    assert called==[None]


def test_retry_cooldown_does_not_block_an_independent_scheduled_pass(settings):
    task=work_tasks.enqueue(settings.database,'pipeline',{'upload_id':'cooling'})
    task.update(next_attempt_at=work_tasks.time.time()+3600)
    with Store(settings.database) as store:
        store.conn.execute("UPDATE background_state SET value_json=? WHERE name='work:pipeline'",(encode(task),))
    seen=[]
    async def scheduled():
        seen.append(True)
        return {'status':'processed','events':1}
    result=asyncio.run(work_tasks.execute(settings.database,'pipeline',scheduled,scheduled=True))
    assert result['events']==1 and seen==[True]
    pending,=work_tasks.poll_work(settings.database)
    assert pending['arguments']['upload_id']=='cooling'
    assert pending['next_attempt_at']>work_tasks.time.time()


def test_image_work_waits_for_reenabled_transcription_without_manual_resume(settings, monkeypatch):
    from test_image_transcription import configure
    configure(settings)
    from serein.deployment import save_settings
    save_settings(settings.database,{'features':{'image_transcription_async':False}})
    task=work_tasks.enqueue_image(settings.database,123)
    asyncio.run(work_tasks.execute(settings.database,task['id'],
        lambda:work_tasks.work(settings,task['id'],task['arguments']),queued_id=task['run_id']))
    save_settings(settings.database,{'features':{'image_transcription_async':True}})
    waiting,=work_tasks.poll_work(settings.database)
    assert waiting['id']==task['id']


def test_dream_keeps_retrying_after_two_failures_without_a_force_request(settings, monkeypatch):
    from serein import background_retry
    from serein.compat import dreams
    from test_dream_no_retry import ready
    from datetime import datetime
    clock=[1000.0]
    monkeypatch.setattr(background_retry,'time',SimpleNamespace(time=lambda:clock[0]))
    monkeypatch.setattr(dreams,'time',SimpleNamespace(time=lambda:clock[0]),raising=False)
    engine=ready(settings)
    stamp=datetime(2026,12,20,4,tzinfo=engine.tz)
    engine._call_dream_model.side_effect=TimeoutError('synthetic failure')
    for attempt,delay in ((1,61),(2,121)):
        with pytest.raises(TimeoutError):
            asyncio.run(engine.generate(None,now=stamp))
        assert engine._call_dream_model.await_count==attempt
        assert asyncio.run(engine.generate(None,now=stamp))['status']=='retry_wait'
        clock[0]+=delay
    restarted=ready(settings)
    result=asyncio.run(restarted.generate(None,now=stamp))
    assert result['status']=='created'
    assert restarted._call_dream_model.await_count==1


def test_nightly_scout_recovers_the_same_day_without_a_dashboard_request(settings, monkeypatch):
    from datetime import datetime
    from zoneinfo import ZoneInfo
    from serein import background_retry
    from serein.compat.scout import Scout
    from test_narrative_candidates import enable_scout
    enable_scout(settings)
    with Store(settings.database) as store:
        store.create('nightly-one','scene','Rain','Orion walks by the window.',metadata={'object_kind':'scene'})
        store.create('nightly-two','scene','Window','Orion returns by the window.',metadata={'object_kind':'scene'})
    clock=[1000.0]
    monkeypatch.setattr(background_retry,'time',SimpleNamespace(time=lambda:clock[0]))
    calls=[]
    async def provider(*args,**kwargs):
        calls.append(True)
        if len(calls)==1:
            raise TimeoutError('synthetic night failure')
        return {'choices':[{'message':{'content':'{"candidates":[]}'}}]}
    monkeypatch.setattr('serein.model_runtime.complete',provider)
    current=datetime.now(ZoneInfo('Asia/Shanghai')).replace(hour=5,minute=0)
    first=asyncio.run(Scout(settings).run_due(current))
    assert first['external_scout_status']=='error'
    assert asyncio.run(Scout(settings).run_due(current))['status']=='retry_wait'
    clock[0]+=61
    second=asyncio.run(Scout(settings).run_due(current))
    assert second['external_scout_status']=='ok'
    assert len(calls)==2



@pytest.mark.parametrize('old_queue,router_only', [(False,False),(True,False),(True,True)])
def test_dropped_image_repair_is_rediscovered_after_restart(settings, monkeypatch, old_queue,router_only):
    from test_image_transcription import configure
    from test_event_handoff import PNG
    from serein.compat.raw_archive import raw_archive
    configure(settings)
    if router_only:
        from serein.deployment import save_settings
        save_settings(settings.database,{'pipeline':{'execution_mode':'api'},'assignments':{
            'image_transcription':'','track_router':'vision','event_curator':'vision','event_writer':'vision'}})
    archive=raw_archive(settings)
    archive.ingest([{'source_event_id':'old','session_id':'picture','role':'user','text':'Book cover',
                 'created_at':'2026-05-10T10:00:00Z','metadata':{'attachments':[{'kind':'image','url':PNG}]}}],source='synthetic')
    archive.update_image_transcription(1,'failed',{'status':'failed','fallback_mode':'presence_only'})
    if old_queue:
        previous=work_tasks.enqueue_image(settings.database,1)
        async def done():return {'status':'cached'}
        asyncio.run(work_tasks.execute(settings.database,previous['id'],done,queued_id=previous['run_id']))
    calls=[]
    async def complete(model,payload):
        calls.append(payload)
        return {'choices':[{'message':{'content':json.dumps({'image_transcriptions':[
            {'input_image':1,'text':'The book','unreadable':False}]})}}]}
    monkeypatch.setattr('serein.image_transcription.complete', complete)
    async def check():
        worker=asyncio.create_task(work_tasks.run(settings))
        try:
            for _ in range(30):
                if archive.get_event(1)['image_transcription_status']=='complete':break
                await asyncio.sleep(.1)
            assert archive.get_event(1)['image_transcription_status']=='complete'
        finally:
            worker.cancel()
            await asyncio.gather(worker,return_exceptions=True)
    asyncio.run(check())
    assert len(calls)==1
    assert work_tasks.poll_work(settings.database)==[]
    # A late failure marker may outlive successful per-image receipts.
    archive.update_image_transcription(1,'failed',{'status':'failed','fallback_mode':'presence_only'})
    work_tasks._restore_missing_images(settings.database)
    retry,=work_tasks.poll_work(settings.database)
    asyncio.run(work_tasks.execute(settings.database,retry['id'],
        lambda:work_tasks.work(settings,retry['id'],retry['arguments']),queued_id=retry['run_id']))
    assert archive.get_event(1)['image_transcription_status']=='complete'
    work_tasks._restore_missing_images(settings.database)
    assert work_tasks.poll_work(settings.database)==[] and len(calls)==1


def test_image_repair_retains_reachable_siblings_when_a_download_fails(settings, monkeypatch):
    from test_image_transcription import configure
    from test_event_handoff import PNG
    from serein.compat.raw_archive import raw_archive
    from serein.extensions import pipeline_images
    from serein.api.chat import transcribe_archived_images
    configure(settings)
    archive=raw_archive(settings)
    archive.ingest([{'source_event_id':'two','session_id':'picture','role':'user','text':'Book pages',
        'created_at':'2026-05-10T10:00:00Z','metadata':{'attachments':[
            {'kind':'image','url':'https://example.invalid/old.png'},{'kind':'image','url':PNG}]}}],source='synthetic')
    original=pipeline_images.image_bytes
    calls=[]
    def image_bytes(url):
        if not url.startswith('data:'):raise OSError('Synthetic expired attachment')
        return original(url)
    async def complete(*args,**kwargs):
        calls.append(True)
        return {'choices':[{'message':{'content':json.dumps({'image_transcriptions':[
            {'input_image':1,'text':'The second page','unreadable':False}]})}}]}
    monkeypatch.setattr(pipeline_images,'image_bytes',image_bytes)
    monkeypatch.setattr('serein.image_transcription.complete',complete)
    with pytest.raises(OSError):
        asyncio.run(transcribe_archived_images(settings,1,pipeline_repair=True))
    event=archive.get_event(1)
    assert event['image_transcription_status']=='failed'
    assert [item['position'] for item in event['image_transcription']['items']]==[2]
    monkeypatch.setattr(pipeline_images,'image_bytes',lambda url:original(PNG))
    asyncio.run(transcribe_archived_images(settings,1,pipeline_repair=True))
    event=archive.get_event(1)
    assert event['image_transcription_status']=='complete'
    assert [item['position'] for item in event['image_transcription']['items']]==[1,2]
    assert len(calls)==2
