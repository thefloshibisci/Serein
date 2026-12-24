"""Persisted foreground-requested work, leased across HTTP/MCP processes."""
import asyncio
import json
import sqlite3
import threading
import time
from contextvars import ContextVar
from pathlib import Path
from uuid import uuid4
from .core.store import Store, encode, is_sqlite_busy

ACTIVE=ContextVar('serein_work',default=None)
SHUTDOWN=ContextVar('serein_work_shutdown',default=None)
LEASE_SECONDS=60
HEARTBEAT_SECONDS=10
STALL_SECONDS=900
INTERRUPTED_FILE_NOTE='整理中断，后台将自动继续；已完成的步骤保留。'


def _get(store,key):
    row=store.conn.execute('SELECT value_json FROM background_state WHERE name=?',('work:'+key,)).fetchone()
    return json.loads(row[0]) if row else {'id':key,'status':'idle','stage':'idle','completed':0,'error':''}


def _save(store,key,value):
    store.conn.execute('INSERT INTO background_state VALUES (?,?) ON CONFLICT(name) DO UPDATE SET value_json=excluded.value_json',('work:'+key,encode(value)))


def ensure_current_lease(store):
    """Fence late responses inside the same transaction as their write."""
    active=ACTIVE.get()
    if not active:return
    database,key,run_id=active
    if store.path!=Path(database):return
    value=_get(store,key)
    if (value.get('run_id')!=run_id or value['status']!='running'
            or value.get('lease_until',0)<time.time()):
        raise asyncio.CancelledError('Work lease expired or reassigned')
    return value


def _recover(value):
    if value['status']=='running' and value.get('lease_until',0)<time.time():
        value.pop('followup_arguments',None)
        if value.get('stop_requested'):
            value.update(status='paused',stage='paused',lease_until=0,error='')
        else:
            value.update(status='interrupted',error='后台任务已中断；已完成的步骤保留，后台将自动继续。')
    return value


def status(database,key):
    with Store(database) as store,store.transaction(immediate=True):
        value=_recover(_get(store,key))
        if value['status']=='interrupted':
            if key=='pipeline' and (upload_id:=value.get('arguments',{}).get('upload_id')):
                _file_note(store,upload_id,INTERRUPTED_FILE_NOTE)
            _save(store,key,value)
        elif value['status']=='paused' and value.get('stop_requested'):
            _save(store,key,value)
        return value


def read_status(store,key):
    value=_get(store,key)
    if value['status']=='running' and _recover(value)['status']!='running':
        # A heartbeat may have renewed the lease since this read.
        return status(store.path,key)
    return value


def _queue(value,arguments):
    value.pop('followup_arguments',None)
    if (arguments or {}).get('upload_id'):value.pop('batch_id',None)
    value.update(status='queued',stage='queued',error='',arguments=arguments or {},run_id=uuid4().hex,
                 result=None,updated_at=time.time(),stop_requested=False,completed=0,events=0,
                 job_id='',attempt=0,prompt_chars=0,next_attempt_at=(arguments or {}).get('_not_before',0),
                 retry_count=(arguments or {}).get('_retry_count',0))
    if value['id'].startswith('import:'):
        value.update(entries_per_second=None,eta_seconds=None,remaining=None,sampled_batches=0)


def _file_note(store,upload_id,note):
    store.conn.execute('INSERT OR REPLACE INTO background_state VALUES (?,?)',
                       ('summary:'+upload_id,encode(note)))


def _finish_file(store,value,result):
    upload_id=value.get('arguments',{}).get('upload_id')
    if upload_id:
        note={'awaiting_agent':'等待 Agent 提交结果。','paused':'整理已暂停。','failed':'本次整理未完成，后台将自动重试，其他文件继续处理。',
              'needs_repair':'本文件的批次需要修复。','retained':'本文件有材料已留待后续处理。'}.get(result['status'])
        _file_note(store,upload_id,note or result.get('note') or '本次整理已结束，请查看原话整理进度。')
    if value.get('file_queue'):
        queue=value['file_queue']
        index=next((i for i,item in enumerate(queue) if item.get('_not_before',0)<=time.time()),
                   min(range(len(queue)),key=lambda i:queue[i].get('_not_before',0)))
        arguments=queue.pop(index)
        followup=value.get('followup_arguments')
        _queue(value,arguments)
        if followup is not None:value['followup_arguments']=followup
        return True
    return False


def _resume_interrupted_file(store,value):
    """A startup tick or another upload may race the first queue poll."""
    if (value['id']!='pipeline' or value['status'] not in ('failed','interrupted')
            or value.get('stop_requested') or not (value.get('arguments') or {}).get('upload_id')):
        return False
    value.pop('followup_arguments',None)
    value['arguments']['_automatic_recovery']=True
    value.update(status='queued',run_id=uuid4().hex,lease_until=0)
    _save(store,'pipeline',value)
    return True


def enqueue(database,key,arguments=None,*,followup_if_running=False):
    with Store(database) as store,store.transaction(immediate=True):
        value=_recover(_get(store,key))
        _resume_interrupted_file(store,value)
        upload_id=(arguments or {}).get('upload_id') if key=='pipeline' else None
        if value['status'] in ('queued','running'):
            if upload_id:
                if (value.get('arguments') or {}).get('upload_id')==upload_id:return value
                queue=value.setdefault('file_queue',[])
                if not any(item.get('upload_id')==upload_id for item in queue):
                    _file_note(store,upload_id,'仅整理此文件的请求已排队。')
                    queue.append(arguments)
                    _save(store,key,value)
                return {'id':key,'status':'queued','arguments':arguments}
            # Neither a scheduled tick nor a file-only pass covers an explicit
            # Continue. Keep one request behind the file queue, without widening it.
            active=value.get('arguments') or {}
            needs_continue=(key=='pipeline' and arguments=={'include_recent':True} and
                            (active.get('upload_id') or (value['status']=='running' and active=={'scheduled':True})))
            if needs_continue or (followup_if_running and (value['status']=='running' or value.get('arguments')!=arguments)):
                value['followup_arguments']=arguments or {}
                _save(store,key,value)
            return value
        if upload_id:
            _file_note(store,upload_id,'仅整理此文件的请求已排队。')
            if arguments in value.get('file_queue',[]):value['file_queue'].remove(arguments)
        _queue(value,arguments)
        _save(store,key,value)
        return value


def enqueue_image(database, message_id, *, pipeline_repair=False):
    """Archive only the source ID, never credentials, in the existing durable queue."""
    key = f'image:{int(message_id)}'
    with Store(database) as store, store.transaction(immediate=True):
        value = _get(store, key)
        if value.get('stop_requested'):
            return value
        if value['status'] != 'idle' and not (pipeline_repair and value['status'] in ('completed','paused')):
            if pipeline_repair and not value.get('arguments',{}).get('pipeline_repair'):
                value.setdefault('arguments',{})['pipeline_repair']=True
                _save(store,key,value)
            return value
        value.update(status='queued', stage='queued', run_id=uuid4().hex,
                     arguments={'message_id': int(message_id),**({'pipeline_repair':True} if pipeline_repair else {})}, attempts=0,
                     updated_at=time.time(), next_attempt_at=0)
        _save(store, key, value)
        return value


def _restore_missing_images(database):
    """Resume old text-only fallbacks, including a crash before queue insertion."""
    with Store(database, read_only=True) as store:
        columns={row[1] for row in store.conn.execute('PRAGMA table_info(raw_events)')}
        if not {'image_transcription_status','image_transcription_json'} <= columns:
            return
        rows=store.conn.execute("""
            SELECT r.id FROM raw_events r
            LEFT JOIN background_state w ON w.name='work:image:' || r.id
            WHERE r.image_transcription_status!='' AND r.image_transcription_status='failed'
              AND json_extract(CASE WHEN json_valid(r.image_transcription_json)
                               THEN r.image_transcription_json END,'$.fallback_mode')='presence_only'
              AND NOT COALESCE(json_extract(w.value_json,'$.stop_requested'),0)
              AND (w.name IS NULL OR json_extract(w.value_json,'$.status') IN ('completed','paused'))
            ORDER BY r.id LIMIT 32
        """).fetchall()
    for row in rows:
        enqueue_image(database,row[0],pipeline_repair=True)


_RECOVERABLE_WORK = """FROM background_state WHERE name LIKE 'work:%'
    AND NOT COALESCE(json_extract(value_json,'$.stop_requested'),0) AND (
    (json_extract(value_json,'$.status')='running' AND COALESCE(json_extract(value_json,'$.lease_until'),0)<?)
    OR json_extract(value_json,'$.status') IN ('interrupted','failed'))"""


_RECOVERABLE_IMAGES = _RECOVERABLE_WORK + " AND name LIKE 'work:image:%'"


def recover_work(database, *, images_only=False):
    """Resume the persisted request and its queue after a crash or retry delay."""
    clause = _RECOVERABLE_IMAGES if images_only else _RECOVERABLE_WORK
    with Store(database) as store, store.transaction(immediate=True):
        rows = store.conn.execute('SELECT value_json ' + clause, (time.time(),)).fetchall()
        for row in rows:
            value = _recover(json.loads(row[0]))
            if value['status'] not in ('interrupted','failed'):
                continue
            value.pop('followup_arguments',None)
            value.update(status='queued', run_id=uuid4().hex, lease_until=0)
            # Automatic continuation reuses accepted steps. It does not turn a
            # prior Continue click into a standing request to rebuild holds.
            if value['id']=='pipeline':
                value.setdefault('arguments', {})['_automatic_recovery'] = True
            _save(store, value['id'], value)


def recover_image_work(database):
    recover_work(database, images_only=True)


def pause(database,key):
    with Store(database) as store,store.transaction(immediate=True):
        value=_recover(_get(store,key))
        if key=='pipeline':
            for item in value.pop('file_queue',[]):_file_note(store,item['upload_id'],'整理已暂停。')
            if value['status']=='queued':_finish_file(store,value,{'status':'paused'})
        if value['status']!='running':value['status']='paused'
        value['stop_requested']=True
        _save(store,key,value)
        return value


def progress(**fields):
    active=ACTIVE.get()
    if not active:return
    database,key,run_id=active
    with Store(database) as store,store.transaction(immediate=True):
        if fields.keys()=={'lease_until'}:
            value=ensure_current_lease(store)
            value.update(fields)
            _save(store,key,value)
            return value
        value=_get(store,key)
        if value.get('run_id')==run_id and value['status']=='running':
            value.update(fields,updated_at=time.time())
            if fields.get('status') in ('failed','interrupted') and value.get('stop_requested'):
                value.update(status='paused',stage='paused',error='')
            _save(store,key,value)


def failure_reason(error):
    import httpx
    from .timeout_diagnostics import timeout_reason
    reason=timeout_reason(error)
    if reason is not None:return reason
    if isinstance(error,httpx.HTTPStatusError):return f'上游返回 HTTP {error.response.status_code}，请检查模型配置。'
    if isinstance(error,httpx.HTTPError):return '无法连接上游模型，请检查地址和网络。'
    if isinstance(error,json.JSONDecodeError):return '模型返回了无法解析的 JSON，后台将自动重试当前阶段。'
    if isinstance(error,ValueError):return str(error)[:500]
    return f'任务未完成（{type(error).__name__}）；已完成的步骤保留。'


async def execute(database,key,operation,*,queued_id=None,scheduled=False):
    with Store(database) as store,store.transaction(immediate=True):
        value=_recover(_get(store,key))
        if scheduled and value.get('stop_requested'):
            return {'status':'paused','task':value}
        if scheduled and _resume_interrupted_file(store,value):
            return {'status':'busy','task':value}
        if scheduled and value['status']=='queued' and value.get('next_attempt_at',0)>time.time():
            arguments=value.get('arguments',{})
            if not arguments.get('scheduled'):
                deferred={**arguments,'_not_before':value['next_attempt_at'],
                          '_retry_count':value.get('retry_count',0)}
                value.setdefault('file_queue',[]).append(deferred)
            value.update(status='interrupted',next_attempt_at=0)
        if queued_id and value.get('next_attempt_at', 0) > time.time():
            return {'status': 'waiting', 'task': value}
        if value['status']=='running' or (value['status']=='queued' and value.get('run_id')!=queued_id):
            return {'status':'busy','task':value}
        if queued_id and (value['status']!='queued' or value.get('run_id')!=queued_id):
            return {'status':'busy','task':value}
        # Never inherit another lease's request after interruption or restart.
        if key=='pipeline' and not queued_id:value.pop('followup_arguments',None)
        previous=dict(value)
        if key=='pipeline':
            if not queued_id:value['arguments']={'scheduled':True} if scheduled else {}
            if upload_id:=value.get('arguments',{}).get('upload_id'):
                _file_note(store,upload_id,'正在整理此文件。')
        run_id=queued_id or uuid4().hex
        value.update(status='running',run_id=run_id,lease_until=time.time()+LEASE_SECONDS,error='',
                     stage='starting',stop_requested=False,updated_at=time.time(),timeout_seconds=0,result=None)
        _save(store,key,value)
    token=ACTIVE.set((database,key,run_id))
    owner=asyncio.current_task()
    loop=asyncio.get_running_loop()
    deadline=asyncio.timeout(STALL_SECONDS)
    async def heartbeat():
        while True:
            await asyncio.sleep(HEARTBEAT_SECONDS)
            try:
                current=progress(lease_until=time.time()+LEASE_SECONDS)
                # Only real work extends the deadline. Long-running models
                # keep their configured request budget plus one lease.
                if current and not deadline.expired():
                    requested=current.get('timeout_seconds') or 0
                    limit=max(STALL_SECONDS,requested+LEASE_SECONDS if requested else 0)
                    deadline.reschedule(loop.time()+limit-(time.time()-current['updated_at']))
            except asyncio.CancelledError:
                owner.cancel()
                return
            except sqlite3.Error as error:
                if not is_sqlite_busy(error):
                    owner.cancel()
                    return
                # Retry only renewal on the next beat. progress rechecks run_id and status.
    beat=asyncio.create_task(heartbeat())
    try:
        async with deadline:
            result=await operation()
        state=result.get('status')
        # Finish under the same lock used by enqueue so a request arriving while
        # a scheduled pass is returning cannot be overwritten or silently lost.
        with Store(database) as store,store.transaction(immediate=True):
            value=ensure_current_lease(store)
            if value.get('stop_requested') or state not in (
                    'current','processed','retained','settled_today','waiting_settlement_window','auto_paused'):
                value.pop('followup_arguments',None)
            if value.get('stop_requested'):
                if key=='pipeline':_finish_file(store,value,{'status':'paused'})
                value.update(status='paused',stage='paused',lease_until=0,updated_at=time.time(),result=result)
                _save(store,key,value)
                return result
            if key=='pipeline' and _finish_file(store,value,result):
                _save(store,key,value)
                return result
            followup=value.pop('followup_arguments',None)
            if followup is not None:
                _queue(value,followup)
            elif state in ('current','settled_today','waiting_settlement_window','auto_paused') and previous['status'] in ('idle','completed','awaiting_agent'):
                value=previous
            else:
                value.update(result=result,status=state if state in ('awaiting_agent','paused','needs_repair','blocked','retry_wait') else 'completed',
                             stage=state or 'completed',lease_until=0,updated_at=time.time(),
                             error=str(result.get('reason','归线材料需要修复')) if state=='needs_repair' else '')
            _save(store,key,value)
        return result
    except asyncio.CancelledError:
        progress(status='interrupted',lease_until=0,followup_arguments=None,error='服务已停止；已完成步骤保留，后台将自动继续。')
        if key=='pipeline':status(database,key)
        raise
    except Exception as error:
        from .background_retry import retry_delay
        saved=status(database,key)
        attempts = max(saved.get('retry_count',0)+1,saved.get('attempts',0))
        retry_fields = {'retry_count':attempts,'next_attempt_at':time.time()+retry_delay(attempts,error)}
        if key!='pipeline':
            progress(status='failed',lease_until=0,error=failure_reason(error),**retry_fields)
            raise
        with Store(database) as store,store.transaction(immediate=True):
            value=_get(store,key)
            if value.get('run_id')==run_id:
                value.update(status='failed',lease_until=0,error=failure_reason(error),**retry_fields)
                value.pop('followup_arguments',None)
                if value.get('stop_requested'):
                    value.update(status='paused',stage='paused',error='')
                    _finish_file(store,value,{'status':'paused'})
                else:
                    if value.get('arguments',{}).get('upload_id'):
                        retry={**value['arguments'],'_automatic_recovery':True,
                               '_not_before':retry_fields['next_attempt_at'],'_retry_count':attempts}
                        value.setdefault('file_queue',[]).append(retry)
                    _finish_file(store,value,{'status':'failed'})
                _save(store,key,value)
        raise
    finally:
        beat.cancel();await asyncio.gather(beat,return_exceptions=True)
        ACTIVE.reset(token)


async def work(settings,key,arguments):
    if key.startswith('image:'):
        from .deployment import read_settings
        from .api.chat import transcribe_archived_images
        if not (arguments.get('pipeline_repair') or read_settings(settings.database)['features'].get('image_transcription_async')):
            return {'status': 'paused', 'pause_reason': 'feature_disabled'}
        attempts = status(settings.database, key).get('attempts', 0) + 1
        progress(attempts=attempts, retryable=False)
        try:
            options={'pipeline_repair':True} if arguments.get('pipeline_repair') else {}
            _text, receipt = await transcribe_archived_images(settings, arguments['message_id'], **options)
            return receipt
        except Exception as error:
            from .background_retry import retry_delay
            retryable = True
            delay = retry_delay(attempts,error)
            progress(retryable=retryable, next_attempt_at=time.time()+delay)
            raise
    if key.startswith('legacy:'):
        from .legacy_migration.web import run as migrate
        shutdown=threading.Event()
        token=SHUTDOWN.set(shutdown)
        batch=asyncio.create_task(asyncio.to_thread(migrate,settings,key.removeprefix('legacy:')))
        try:return await asyncio.shield(batch)
        except asyncio.CancelledError:
            shutdown.set()
            await batch
            raise
        finally:SHUTDOWN.reset(token)
    if key=='pipeline':
        from .extensions.pipeline import _advance
        if arguments.get('scheduled'):
            from .extensions.pipeline import _scheduled_advance
            return await _scheduled_advance(settings.database)
        events=0;deferred=0;skipped=0;protected=[];curator_omissions=[]
        # This worker is explicitly enqueued by Continue; scheduled_advance does
        # not set this flag. Recheck at most the first held batch per request.
        retry_repair=not arguments.get('_automatic_recovery',False);continued_batches=set()
        while True:
            if upload_id:=arguments.get('upload_id'):
                from .extensions.import_summary import advance_file
                result=await advance_file(settings.database,upload_id)
                if result['status']=='awaiting_agent':result['upload_id']=upload_id
            else:
                result=await _advance(settings.database,include_recent=arguments.get('include_recent',True),retry_repair=retry_repair)
            retry_repair=False
            events+=result.get('events',0)
            deferred+=result.get('deferred',0);skipped+=result.get('skipped',0)
            protected.extend(result.get('protected_deferrals',[]))
            batch_curator_omissions=result.get('curator_omission_deferrals',[])
            curator_omissions.extend(batch_curator_omissions)
            result={**result,'deferred':deferred,'skipped':skipped,'protected_deferrals':protected,
                    'curator_omission_deferrals':curator_omissions}
            progress(events=events)
            if result['status']=='retained' or (result['status']=='paused' and result.get('job_id')) or result['status']=='routed' or (result['status']=='needs_repair' and not result.get('blocked_scopes')):
                batch_id=result.get('batch_id') or result.get('job_id')
                if batch_id and batch_id not in continued_batches:
                    continued_batches.add(batch_id)
                    continue  # Try independent chats once per newly held/routed batch.
                return {**result,'events':events}  # Never spin on an unchanged hold.
            if result['status']!='processed':return {**result,'events':events}
            if not result.get('processed_originals',0):
                if batch_curator_omissions or result.get('retained_materials'):
                    continue  # Host-retained scope is excluded today; process other ready scopes.
                return {**result,'status':'current','events':events,'note':'本批需要后续上下文，原话仍待整理；不会反复请求同一批。'}
    from .imports import advance_import, DEFAULT_BATCH_SIZE, LARGE_BATCH_SIZE
    identifier=key.removeprefix('import:')
    batch_size=LARGE_BATCH_SIZE if arguments.get('large_batch') is True else DEFAULT_BATCH_SIZE
    seconds_per_entry=None;samples=0
    while True:
        started=time.monotonic()
        batch=asyncio.create_task(asyncio.to_thread(advance_import,settings,identifier,batch_size=batch_size))
        try:result=await asyncio.shield(batch)
        except asyncio.CancelledError:
            await batch  # finish the bounded disk batch before releasing its lease
            raise
        duration=time.monotonic()-started
        processed=result['batch_processed']
        if processed:
            current=duration/processed
            seconds_per_entry=current if seconds_per_entry is None else .3*current+.7*seconds_per_entry
            samples+=1
        remaining=result['total']-result['processed']
        eta=remaining*seconds_per_entry if samples>=3 else None
        progress(stage='importing',completed=result['processed'],total=result['total'],
                 failed=result['failed'],result=result,remaining=remaining,sampled_batches=samples,
                 entries_per_second=1/seconds_per_entry if seconds_per_entry else None,
                 eta_seconds=0 if not remaining else eta)
        if result['status']=='completed':return result
        if status(settings.database,key).get('stop_requested'):return {**result,'status':'paused'}


def _rotate_waiting_file(database):
    with Store(database) as store, store.transaction(immediate=True):
        value=_get(store,'pipeline')
        if (value['status']!='queued' or value.get('next_attempt_at',0)<=time.time()
                or not value.get('arguments',{}).get('upload_id')
                or not any(item.get('_not_before',0)<=time.time() for item in value.get('file_queue',[]))):
            return
        value['file_queue'].append(value['arguments'])
        _finish_file(store,value,{'status':'retry_wait'})
        _save(store,'pipeline',value)


_DISABLED_IMAGES = """FROM background_state WHERE name LIKE 'work:image:%'
    AND json_extract(value_json,'$.status')='paused'
    AND json_extract(value_json,'$.result.pause_reason')='feature_disabled'
    AND NOT COALESCE(json_extract(value_json,'$.stop_requested'),0)"""


def _resume_enabled_images(database):
    from .deployment import read_from_store
    with Store(database) as store, store.transaction(immediate=True):
        if not read_from_store(store)['features'].get('image_transcription_async'):
            return
        for row in store.conn.execute('SELECT value_json '+_DISABLED_IMAGES).fetchall():
            value=json.loads(row[0])
            value.update(status='queued',run_id=uuid4().hex,lease_until=0,next_attempt_at=0)
            _save(store,value['id'],value)


def poll_work(database):
    with Store(database, read_only=True) as store:
        needs_recovery = store.conn.execute('SELECT 1 ' + _RECOVERABLE_WORK + ' LIMIT 1', (time.time(),)).fetchone()
        if needs_recovery:
            recover_work(database)
        if store.conn.execute('SELECT 1 '+_DISABLED_IMAGES+' LIMIT 1').fetchone():
            from .deployment import read_from_store
            if read_from_store(store)['features'].get('image_transcription_async'):
                _resume_enabled_images(database)
        waiting=store.conn.execute("SELECT value_json FROM background_state WHERE name='work:pipeline'").fetchone()
        if waiting:
            value=json.loads(waiting[0])
            if (value['status']=='queued' and value.get('next_attempt_at',0)>time.time()
                    and any(item.get('_not_before',0)<=time.time() for item in value.get('file_queue',[]))):
                _rotate_waiting_file(database)
        return [json.loads(row[0]) for row in store.conn.execute(
            "SELECT value_json FROM background_state WHERE name LIKE 'work:%' AND json_extract(value_json,'$.status')='queued'")]


async def run(settings):
    """Poll durable work continuously while independent task keys make progress."""
    running={}
    restore_images_at=0
    async def perform(value):
        try:
            await execute(settings.database,value['id'],
                          lambda:work(settings,value['id'],value.get('arguments',{})),queued_id=value['run_id'])
        except Exception:
            pass  # execute persists the failure and its automatic retry time.
    try:
        while True:
            try:
                queued = await asyncio.to_thread(poll_work, settings.database)
                if time.monotonic()>=restore_images_at:
                    restore_images_at=time.monotonic()+180
                    await asyncio.to_thread(_restore_missing_images,settings.database)
            except sqlite3.Error as error:
                if not is_sqlite_busy(error):
                    raise
                queued = ()
            for key,task in list(running.items()):
                if task.done():
                    await asyncio.gather(task,return_exceptions=True)
                    del running[key]
            for value in queued:
                if value['id'] in running or value.get('next_attempt_at',0)>time.time():
                    continue
                running[value['id']]=asyncio.create_task(perform(value),name='work:'+value['id'])
            await asyncio.sleep(.5)
    finally:
        for task in running.values():
            task.cancel()
        await asyncio.gather(*running.values(),return_exceptions=True)
