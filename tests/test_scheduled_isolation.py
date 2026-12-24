"""A broken batch never monopolizes the scheduler."""
import asyncio
from datetime import datetime, timedelta
import json
import pytest

from test_public_features import settings, ingest, output_for
from test_route_scope_holds import Clock, api, seed
from serein.core.store import Store
from serein.extensions import pipeline as p


@pytest.mark.parametrize('fault',['source','writer','post_commit'])
def test_independent_window_proceeds_after_a_failed_scheduled_batch(settings,monkeypatch,fault):
    db=settings.database
    Clock.value=datetime(2026,10,11,3,10,tzinfo=p.TZ)
    calls=api(settings,monkeypatch,lambda request:output_for(request['role'],request))
    ingest(settings)
    p.initialize(db)
    first=p.new_batch(db,False,clock=Clock.value)
    seed(settings,session='different',start=Clock.value-timedelta(hours=2),count=1)
    original=p.settle
    def inject(*args,**kwargs):
        if args[1]['id']==first['id']:
            if fault=='post_commit':
                original(*args,**kwargs)
            raise RuntimeError('synthetic local interruption')
        return original(*args,**kwargs)
    if fault=='source':
        with Store(db) as store:
            store.conn.execute("UPDATE raw_events SET metadata_json=json_set(metadata_json,'$.discarded',1) WHERE id=1")
    else:
        monkeypatch.setattr(p,'settle',inject)
    for _ in range(3):
        asyncio.run(p.scheduled_advance(db))
    with Store(db,read_only=True) as store:
        done={r[0] for r in store.conn.execute('SELECT raw_id FROM raw_processing')}
        assert done==({1,2,3,4} if fault=='post_commit' else {3,4})
        if fault!='post_commit':
            assert store.conn.execute("SELECT count(*) FROM pipeline_pending_materials WHERE status='open'").fetchone()[0]==1
    first_calls=len(calls)
    if fault=='source':
        assert first_calls==3
        with Store(db) as store:
            store.conn.execute("UPDATE raw_events SET metadata_json=json_remove(metadata_json,'$.discarded') WHERE id=1")
    monkeypatch.setattr(p,'settle',original)
    Clock.value+=timedelta(hours=7)
    for _ in range(4):
        asyncio.run(p.scheduled_advance(db))
    with Store(db,read_only=True) as store:
        assert {r[0] for r in store.conn.execute('SELECT raw_id FROM raw_processing')}=={1,2,3,4}
        assert store.conn.execute("SELECT count(*) FROM pipeline_pending_materials WHERE status IN ('open','running')").fetchone()[0]==0
        assert store.conn.execute("SELECT count(*) FROM fact_events WHERE item_type='event'").fetchone()[0]==2
    if fault!='source':
        assert len(calls)==first_calls


def test_old_material_reenters_even_when_every_tick_has_fresh_dialogue(settings,monkeypatch):
    db=settings.database
    Clock.value=datetime(2026,10,11,3,10,tzinfo=p.TZ)
    def respond(request):
        if request['role']=='event_writer' and Clock.value.day==11:
            return {'evidence_sufficient':False,'self_review':{}}
        return output_for(request['role'],request)
    api(settings,monkeypatch,respond)
    ingest(settings)
    assert asyncio.run(p.scheduled_advance(db))['pending']==2
    Clock.value+=timedelta(days=1)
    for index in range(3):
        seed(settings,session=f'different-{index}',start=Clock.value-timedelta(hours=2),count=1)
        asyncio.run(p.scheduled_advance(db))
    with Store(db,read_only=True) as store:
        assert {1,2}.issubset(r[0] for r in store.conn.execute('SELECT raw_id FROM raw_processing'))
    for _ in range(2):
        asyncio.run(p.scheduled_advance(db))
    with Store(db,read_only=True) as store:
        assert store.conn.execute('SELECT count(*) FROM raw_processing').fetchone()[0]==8


def test_stall_notice_is_persistent_private_deduplicated_and_clears(settings,monkeypatch,caplog):
    from fastapi.testclient import TestClient
    from serein.api.http import create_app
    db=settings.database
    Clock.value=datetime(2026,10,11,3,10,tzinfo=p.TZ)
    api(settings,monkeypatch,lambda request:output_for(request['role'],request))
    ingest(settings)
    p.initialize(db)
    p.new_batch(db,False,clock=Clock.value)
    with Store(db) as store:
        store.conn.execute("UPDATE raw_events SET metadata_json=json_set(metadata_json,'$.discarded',1) WHERE id=1")
    for _ in range(3):
        asyncio.run(p.scheduled_advance(db))
        p.initialize(db)
        Clock.value+=timedelta(hours=25)
    assert sum('pipeline_stalled' in line for line in caplog.messages)==1
    client=TestClient(create_app(settings,token='test',live=True),headers={'Authorization':'Bearer test'})
    report=client.get('/v1/pipeline/recovery').json()
    issue,=report['issues']
    assert issue['originals']==2 and issue['alerted_at'] and issue['next_retry_at']
    assert 'Book club' not in json.dumps(report)
    with Store(db) as store:
        store.conn.execute("UPDATE raw_events SET metadata_json=json_remove(metadata_json,'$.discarded') WHERE id=1")
    asyncio.run(p.scheduled_advance(db))
    assert client.get('/v1/pipeline/recovery').json()['issues']==[]


@pytest.mark.parametrize('stage',p.ROLES)
def test_accepted_response_survives_interruption_before_next_stage(settings,monkeypatch,stage):
    from serein import work_tasks
    db=settings.database
    ingest(settings)
    Clock.value=datetime(2026,10,11,3,10,tzinfo=p.TZ)
    calls=api(settings,monkeypatch,lambda request:output_for(request['role'],request))
    progress=work_tasks.progress
    interrupted=[]
    def lost_reply(**fields):
        if not interrupted and fields.get('error')=='' and calls and calls[-1]['role']==stage:
            interrupted.append(True)
            raise RuntimeError('synthetic disconnect after response receipt')
        return progress(**fields)
    monkeypatch.setattr(work_tasks,'progress',lost_reply)
    asyncio.run(p.scheduled_advance(db))
    assert interrupted
    Clock.value+=timedelta(minutes=10)
    p.initialize(db)
    for _ in range(3):
        asyncio.run(p.scheduled_advance(db))
    assert [item['role'] for item in calls]==list(p.ROLES)
    with Store(db,read_only=True) as store:
        assert store.conn.execute("SELECT count(*) FROM pipeline_attempts WHERE error=''").fetchone()[0]==3
        assert store.conn.execute('SELECT count(*) FROM raw_processing').fetchone()[0]==2
        assert store.conn.execute('SELECT count(*) FROM fact_events').fetchone()[0]==1


@pytest.mark.parametrize('seed_value',[13,37,101])
def test_repeated_delivery_restart_and_concurrent_automatic_ticks(settings,monkeypatch,seed_value,caplog):
    import random
    from types import SimpleNamespace
    from serein.compat.raw_archive import raw_archive
    from serein.model_runtime import UpstreamError
    rng=random.Random(seed_value)
    db=settings.database
    archive=raw_archive(settings)
    start=datetime(2026,10,11,20,0,tzinfo=p.TZ)
    Clock.value=start.replace(hour=21,minute=49)
    def add(session,key,role,stamp):
        message={'source_event_id':session+key,'session_id':session,'role':role,
                 'text':'Synthetic reading group '+key,'created_at':stamp.isoformat()}
        for _ in range(rng.randint(1,3)):
            archive.ingest([dict(message)],source='test')
    def pair(session,day):
        moment=start+timedelta(days=day,minutes=rng.randint(1,8))
        add(session,str(day)+'u','user',moment)
        add(session,str(day)+'a','assistant',moment+timedelta(minutes=1))
    failures=[]
    def respond(request):
        if request['role']=='event_curator':
            window=request['component']['messages'][0]['original_session_id']
            if window=='late' and not failures:
                failures.append(Clock.value)
                raise UpstreamError(SimpleNamespace(status_code=429,headers={'Retry-After':'120'}))
        return output_for(request['role'],request)
    api(settings,monkeypatch,respond)
    async def compete():
        return await asyncio.gather(p.scheduled_advance(db),p.scheduled_advance(db))
    seed(settings,session='late',start=start,count=6)
    asyncio.run(p.scheduled_advance(db))
    with Store(db,read_only=True) as store:
        assert store.conn.execute('SELECT count(*) FROM pipeline_routes').fetchone()[0]==12
    add('late','tail','assistant',start.replace(hour=22,minute=24))
    pair('quiet',0)
    pair('revoked',0)
    with Store(db) as store:
        store.conn.execute("UPDATE raw_events SET metadata_json=json_set(metadata_json,'$.discarded',1) WHERE session_id='revoked'")
    for day in range(4):
        pair('active',day)
        Clock.value=(start+timedelta(days=day+1)).replace(hour=3,minute=10)
        p.initialize(db)
        for _ in range(5 if day==0 else 2):
            asyncio.run(compete())
            Clock.value+=timedelta(minutes=rng.choice([1,3,7]))
        Clock.value+=timedelta(minutes=10)
        asyncio.run(compete())
        with Store(db,read_only=True) as store:
            expected={r[0] for r in store.conn.execute("SELECT id FROM raw_events WHERE session_id!='revoked'")}
            settled={r[0] for r in store.conn.execute("SELECT raw_id FROM raw_processing WHERE outcome='settled'")}
            assert expected==settled and len(settled)==17+day*2
            assert store.conn.execute('SELECT count(*) FROM raw_processing').fetchone()[0]==len(expected)
            assert store.conn.execute("SELECT count(*) FROM pipeline_pending_materials WHERE status='open'").fetchone()[0]==1
    assert len(failures)==1
    assert sum('pipeline_stalled' in message for message in caplog.messages)==1
