"""Scheduled recovery using synthetic sources and a controllable upstream."""
import asyncio
import json
import pytest

from test_public_features import settings, ingest, synthetic_runner
from serein.core.store import Store, encode
from serein.extensions import pipeline as p


def test_late_assistant_suffix_settles_without_opening_admin(settings, monkeypatch):
    from datetime import datetime, timedelta
    from test_route_scope_holds import Clock, api
    from test_public_features import output_for
    from serein.compat.raw_archive import raw_archive

    Clock.value = datetime(2026, 10, 10, 21, 49, tzinfo=p.TZ)
    archive = raw_archive(settings)
    start = Clock.value.replace(hour=20, minute=30)
    archive.ingest([
        {'source_event_id':f'pair-{i}-{role}', 'session_id':'late', 'role':role,
         'text':f'Book club {i} {role}',
         'created_at':(start+timedelta(minutes=i*10+offset)).isoformat()}
        for i in range(6) for role,offset in [('user',0),('assistant',1)]
    ], source='test')
    calls = api(settings, monkeypatch, lambda request: output_for(request['role'], request))
    assert asyncio.run(p.scheduled_advance(settings.database))['status'] == 'current'
    archive.ingest([
        {'source_event_id':'late-answer', 'session_id':'late', 'role':'assistant',
         'text':'One more book club detail', 'created_at':Clock.value.replace(hour=22, minute=24).isoformat()},
        {'source_event_id':'next-user', 'session_id':'late', 'role':'user',
         'text':'We will bring tea', 'created_at':Clock.value.replace(hour=22, minute=29).isoformat()},
        {'source_event_id':'next-answer', 'session_id':'late', 'role':'assistant',
         'text':'Agreed to bring tea', 'created_at':Clock.value.replace(hour=22, minute=30).isoformat()},
    ], source='test')
    Clock.value = Clock.value.replace(hour=22, minute=51)
    asyncio.run(p.scheduled_advance(settings.database))
    Clock.value = Clock.value + timedelta(days=1)
    Clock.value = Clock.value.replace(hour=3, minute=10)
    for _ in range(5):
        asyncio.run(p.scheduled_advance(settings.database))
    with Store(settings.database, read_only=True) as store:
        assert {row[0] for row in store.conn.execute('SELECT raw_id FROM raw_processing')} == set(range(1,16))
        assert store.conn.execute("SELECT count(*) FROM pipeline_pending_materials WHERE status IN ('open','running')").fetchone()[0] == 0
        assert store.conn.execute('SELECT count(*) FROM raw_events').fetchone()[0] == 15
    assert sum(request['role'] == 'event_writer' for request in calls) == 1


def test_code_or_prompt_edit_does_not_stop_a_current_contract_task(settings):
    ingest(settings)
    p.initialize(settings.database)
    batch = p.new_batch(settings.database, True)
    with Store(settings.database) as store:
        data = json.loads(batch['input_json'])
        data['runtime_revision'] = 'earlier-code-and-prompt-files'
        store.conn.execute('UPDATE pipeline_batches SET input_json=? WHERE id=?',
                           (encode(data), batch['id']))
    result = asyncio.run(p.advance(settings.database, include_recent=True, runner=synthetic_runner))
    assert result['status'] == 'processed'
    assert result['processed_originals'] == 2
    with Store(settings.database, read_only=True) as store:
        assert store.conn.execute('SELECT count(*) FROM raw_processing').fetchone()[0] == 2


def test_old_unrouted_hold_recovers_on_schedule_without_manual_resume(settings, monkeypatch):
    from datetime import datetime
    from test_route_scope_holds import Clock, api
    from test_public_features import output_for
    ingest(settings)
    p.initialize(settings.database)
    batch = p.new_batch(settings.database, True)
    with Store(settings.database) as store:
        data = json.loads(batch['input_json'])
        data['routing_evidence_error'] = 'No bounded historical pre-routing Track frame: synthetic'
        store.conn.execute('UPDATE pipeline_batches SET input_json=? WHERE id=?', (encode(data), batch['id']))
        batch['input_json'] = encode(data)
    p.mark_needs_repair(settings.database, batch, p.RoutingRecoveryError(data['routing_evidence_error']))
    Clock.value = datetime(2026, 10, 11, 3, 10, tzinfo=p.TZ)
    calls = api(settings, monkeypatch, lambda request: output_for(request['role'], request))
    for _ in range(3):
        asyncio.run(p.scheduled_advance(settings.database))
    with Store(settings.database, read_only=True) as store:
        assert store.conn.execute('SELECT count(*) FROM raw_processing').fetchone()[0] == 2
        assert store.conn.execute('SELECT status FROM pipeline_batches WHERE id=?', (batch['id'],)).fetchone()[0] == 'superseded_repair'
        assert store.conn.execute("SELECT count(*) FROM pipeline_pending_materials WHERE status IN ('open','running')").fetchone()[0] == 0
    assert sum(request['role'] == 'event_writer' for request in calls) == 1


def test_network_failure_budget_waits_then_resumes_without_reset(settings, monkeypatch):
    from datetime import datetime, timedelta
    from test_route_scope_holds import Clock, api
    from test_public_features import output_for
    ingest(settings)
    Clock.value = datetime(2026, 10, 11, 3, 10, tzinfo=p.TZ)
    monkeypatch.setattr(p, 'datetime', Clock)
    async def unavailable(role, request):
        raise OSError('Synthetic connection interrupted')
    for _ in range(2):
        with pytest.raises(OSError):
            asyncio.run(p.advance(settings.database, include_recent=True, runner=unavailable))
    failed = asyncio.run(p.advance(settings.database, include_recent=True, runner=unavailable))
    assert failed['status'] == 'retry_wait'
    assert failed['failures'] == 3
    retry_at = datetime.fromisoformat(failed['next_retry_at'])
    assert retry_at > Clock.value
    api(settings, monkeypatch, lambda request: output_for(request['role'], request))
    Clock.value = retry_at + timedelta(seconds=1)
    for _ in range(3):
        asyncio.run(p.scheduled_advance(settings.database))
    with Store(settings.database, read_only=True) as store:
        assert store.conn.execute('SELECT count(*) FROM raw_processing').fetchone()[0] == 2
        assert store.conn.execute('SELECT max(failures) FROM pipeline_job_failures').fetchone()[0] == 3


def test_unrecoverable_frozen_scope_does_not_hold_later_exchanges(settings, monkeypatch):
    from datetime import datetime
    from test_route_scope_holds import Clock, api
    from test_public_features import output_for
    ingest(settings)
    p.initialize(settings.database)
    batch=p.new_batch(settings.database, True)
    with Store(settings.database) as store:
        data=json.loads(batch['input_json'])
        data['routing_messages'][0]['original_session_id']='invalid-frozen-window'
        batch['input_json']=encode(data)
        store.conn.execute('UPDATE pipeline_batches SET input_json=? WHERE id=?',(batch['input_json'],batch['id']))
    p.mark_needs_repair(settings.database,batch,p.RoutingRecoveryError('Invalid legacy frozen scope'))
    ingest(settings,2)
    Clock.value=datetime(2026,10,11,3,10,tzinfo=p.TZ)
    api(settings,monkeypatch,lambda request:output_for(request['role'],request))
    for _ in range(3):
        asyncio.run(p.scheduled_advance(settings.database))
    with Store(settings.database,read_only=True) as store:
        assert {row[0] for row in store.conn.execute('SELECT raw_id FROM raw_processing')} == {3,4}
        assert store.conn.execute('SELECT count(*) FROM raw_events').fetchone()[0] == 4
        held=store.conn.execute('SELECT status,result_json FROM pipeline_batches WHERE id=?',(batch['id'],)).fetchone()
        assert held['status']=='waiting_materials'
        assert json.loads(held['result_json'])['next_retry_at']
        assert store.conn.execute('SELECT completed FROM pipeline_schedule').fetchone()[0]==0
    from fastapi.testclient import TestClient
    from serein.api.http import create_app
    client=TestClient(create_app(settings,token='test',live=True),headers={'Authorization':'Bearer test'})
    response=client.get('/v1/pipeline/status')
    assert response.status_code == 200
    hold,=response.json()['blocked_scopes']
    assert hold['hold_status']=='waiting_materials' and hold['next_retry_at']


def test_ninety_days_without_admin_resumes_late_and_rate_limited_windows(settings, monkeypatch):
    from datetime import datetime, timedelta
    from types import SimpleNamespace
    from test_route_scope_holds import Clock, api
    from test_public_features import output_for
    from serein.compat.raw_archive import raw_archive
    from serein.model_runtime import UpstreamError

    db=settings.database
    archive=raw_archive(settings)
    start=datetime(2026,6,1,20,30,tzinfo=p.TZ)
    def add(session,key,stamp,role='user'):
        archive.ingest([{'source_event_id':f'{session}-{key}','session_id':session,'role':role,
                        'text':f'Book club {session} {key}','created_at':stamp.isoformat()}],source='test')
    for i in range(6):
        for role,offset in [('user',0),('assistant',1)]:
            add('late',f'first-{i}-{role}',start+timedelta(minutes=i*10+offset),role)
    Clock.value=start.replace(hour=21,minute=49)
    rate_limited=[]
    def respond(request):
        first=request.get('messages') or request.get('component',{}).get('messages',[])
        session=first[0]['original_session_id'] if first else ''
        if request['role']=='event_curator' and session=='retry' and not rate_limited:
            rate_limited.append(Clock.value)
            raise UpstreamError(SimpleNamespace(status_code=429,headers={'Retry-After':'120'}))
        return output_for(request['role'],request)
    calls=api(settings,monkeypatch,respond)
    asyncio.run(p.scheduled_advance(db))
    add('late','late-answer',start.replace(hour=22,minute=24),'assistant')
    add('late','next-user',start.replace(hour=22,minute=29))
    add('late','next-answer',start.replace(hour=22,minute=30),'assistant')
    for session in ('low-frequency','retry'):
        add(session,'once-user',start)
        add(session,'once-answer',start+timedelta(minutes=1),'assistant')
    Clock.value=start.replace(hour=22,minute=51)
    asyncio.run(p.scheduled_advance(db))
    expected=set()
    for day in range(90):
        stamp=start+timedelta(days=day)
        add('steady',f'day-{day}-user',stamp)
        add('steady',f'day-{day}-answer',stamp+timedelta(minutes=1),'assistant')
        Clock.value=(stamp+timedelta(days=1)).replace(hour=3,minute=10)
        # Recreate startup state each day. All progress is driven by scheduled
        # work, with no status GET, explicit retry, include_recent or repair API.
        p.initialize(db)
        for _ in range(7 if day==0 else 1):
            asyncio.run(p.scheduled_advance(db))
        if day==0:
            Clock.value+=timedelta(minutes=5)
            for _ in range(3):
                asyncio.run(p.scheduled_advance(db))
        with Store(db,read_only=True) as store:
            expected={row[0] for row in store.conn.execute('SELECT id FROM raw_events')}
            actual={row[0] for row in store.conn.execute('SELECT raw_id FROM raw_processing')}
            assert actual==expected, f'day {day}: unsettled {sorted(expected-actual)}'
    with Store(db,read_only=True) as store:
        assert len(expected)==199
        assert store.conn.execute("SELECT count(*) FROM pipeline_pending_materials WHERE status IN ('open','running')").fetchone()[0]==0
        assert store.conn.execute("SELECT count(*) FROM raw_processing WHERE outcome='settled'").fetchone()[0]==199
        assert store.conn.execute("SELECT count(*) FROM raw_processing WHERE outcome!='settled'").fetchone()[0]==0
        assert store.conn.execute("SELECT count(*) FROM fact_events").fetchone()[0]==93
    assert len(rate_limited)==1
    assert len(calls)<320


def test_writer_deferral_rechecks_only_the_remaining_sources_without_admin(settings,monkeypatch):
    from datetime import datetime, timedelta
    from test_route_scope_holds import Clock, api
    from test_public_features import output_for
    ingest(settings)
    Clock.value=datetime(2026,10,11,3,10,tzinfo=p.TZ)
    def respond(request):
        if request['role']=='event_writer' and Clock.value.day==11:
            return {'evidence_sufficient':False,'self_review':{}}
        return output_for(request['role'],request)
    calls=api(settings,monkeypatch,respond)
    first=asyncio.run(p.scheduled_advance(settings.database))
    assert first['pending']==2 and first['events']==0
    for _ in range(3):asyncio.run(p.scheduled_advance(settings.database))
    assert [r['role'] for r in calls]==['track_router','event_curator','event_writer']
    with Store(settings.database,read_only=True) as store:
        assert store.conn.execute('SELECT completed FROM pipeline_schedule').fetchone()[0]==0
        assert store.conn.execute('SELECT count(*) FROM raw_processing').fetchone()[0]==0
    Clock.value+=timedelta(days=1)
    p.initialize(settings.database)
    result=asyncio.run(p.scheduled_advance(settings.database))
    assert result['events']==1 and result['processed_originals']==2
    assert [r['role'] for r in calls][-2:]==['event_curator','event_writer']
    assert sum(r['role']=='track_router' for r in calls)==1
    with Store(settings.database,read_only=True) as store:
        assert store.conn.execute('SELECT count(*) FROM fact_events').fetchone()[0]==1
        assert store.conn.execute("SELECT status FROM pipeline_pending_materials").fetchone()[0]=='resolved'


@pytest.mark.parametrize('old_status',['paused_failure','waiting_materials','retry_wait'])
def test_unfinished_old_contract_and_bad_deadline_do_not_need_admin(settings,monkeypatch,old_status):
    from datetime import datetime
    from test_route_scope_holds import Clock, api
    from test_public_features import output_for
    ingest(settings)
    Clock.value=datetime(2026,10,11,3,10,tzinfo=p.TZ)
    api(settings,monkeypatch,lambda request:output_for(request['role'],request))
    p.initialize(settings.database)
    batch=p.new_batch(settings.database,True)
    frozen=json.loads(batch['input_json'])
    if old_status!='retry_wait':frozen['contract']='legacy-format'
    with Store(settings.database) as store:
        store.conn.execute("UPDATE pipeline_batches SET status=?,input_json=?,result_json=? WHERE id=?",
            (old_status,encode(frozen),encode({'next_retry_at':'invalid time'}),batch['id']))
    for _ in range(2):asyncio.run(p.scheduled_advance(settings.database))
    with Store(settings.database,read_only=True) as store:
        assert store.conn.execute('SELECT count(*) FROM raw_processing').fetchone()[0]==2
        assert store.conn.execute("SELECT count(*) FROM pipeline_pending_materials WHERE status IN ('open','running')").fetchone()[0]==0


def test_oversized_batch_automatically_splits_complete_dialogues(settings,monkeypatch):
    from datetime import datetime,timedelta
    from test_route_scope_holds import Clock,api
    from test_pipeline_batch_recovery import seed,short_output
    from serein.deployment import save_settings
    db=settings.database
    Clock.value=datetime(2026,10,11,3,10,tzinfo=p.TZ)
    seed(settings,count=4,size=1500,session='oversize')
    save_settings(db,{'pipeline':{'max_prompt_chars':1,'max_input_chars':100000}})
    calls=api(settings,monkeypatch,lambda request:short_output(request['role'],request))
    held=asyncio.run(p.scheduled_advance(db))
    assert not calls and held['status']=='retained' and held['split_limit']
    save_settings(db,{'pipeline':{'max_prompt_chars':200000}})
    Clock.value+=timedelta(minutes=2)
    for _ in range(5):asyncio.run(p.scheduled_advance(db))
    with Store(db,read_only=True) as store:
        assert store.conn.execute('SELECT count(*) FROM raw_processing').fetchone()[0]==8
        assert store.conn.execute("SELECT count(*) FROM pipeline_batches WHERE status='done'").fetchone()[0]>=2
        assert store.conn.execute("SELECT count(*) FROM pipeline_pending_materials WHERE status IN ('open','running')").fetchone()[0]==0


def test_later_settlement_receipt_clears_stale_reservation_without_writing_again(settings,monkeypatch):
    from datetime import datetime
    from test_route_scope_holds import Clock,api
    from test_pipeline_pending import stale_adoption
    item=stale_adoption(settings)
    Clock.value=datetime(2026,10,11,3,10,tzinfo=p.TZ)
    calls=api(settings,monkeypatch,lambda request:pytest.fail('Already settled originals were resubmitted'))
    with Store(settings.database,read_only=True) as store:
        before=[tuple(row) for row in store.conn.execute("SELECT * FROM raw_processing ORDER BY raw_id")]
        events=[tuple(row) for row in store.conn.execute("SELECT * FROM fact_events ORDER BY item_id")]
    asyncio.run(p.scheduled_advance(settings.database))
    assert not calls
    with Store(settings.database,read_only=True) as store:
        assert before==[tuple(row) for row in store.conn.execute("SELECT * FROM raw_processing ORDER BY raw_id")]
        assert events==[tuple(row) for row in store.conn.execute("SELECT * FROM fact_events ORDER BY item_id")]
        row=store.conn.execute("SELECT * FROM pipeline_pending_materials WHERE id=?",(item['id'],)).fetchone()
        assert row['status']=='resolved'
        assert json.loads(row['resolved_event_ids_json'])==item['resolved_event_ids']


def test_scheduled_first_group_transport_error_allows_sibling_then_retries_only_itself(settings,monkeypatch):
    from datetime import datetime,timedelta
    from test_route_scope_holds import Clock,api
    from test_pipeline_pending import isolation_inputs,isolation_output
    isolation_inputs(settings)
    Clock.value=datetime(2026,10,11,3,10,tzinfo=p.TZ)
    writers=[]
    def respond(request):
        if request['role']=='event_writer':
            writers.append(tuple(m['id'] for m in request['messages']))
            if len(writers)==1:raise OSError('Synthetic isolated connection interrupted')
        return isolation_output(request['role'],request)
    api(settings,monkeypatch,respond)
    first=asyncio.run(p.scheduled_advance(settings.database))
    assert writers==[(1,2),(3,4)]
    assert first['status']=='retained' and first['events']==1
    with Store(settings.database,read_only=True) as store:
        assert {r[0] for r in store.conn.execute('SELECT raw_id FROM raw_processing')}=={3,4}
        assert store.conn.execute("SELECT count(*) FROM pipeline_pending_materials WHERE status='open'").fetchone()[0]==1
    asyncio.run(p.scheduled_advance(settings.database))
    assert writers==[(1,2),(3,4)]
    Clock.value+=timedelta(minutes=2)
    asyncio.run(p.scheduled_advance(settings.database))
    assert writers==[(1,2),(3,4),(1,2)]
    with Store(settings.database,read_only=True) as store:
        assert len(list(store.conn.execute('SELECT raw_id FROM raw_processing')))==4
        assert store.conn.execute('SELECT count(*) FROM fact_events').fetchone()[0]==2
        assert store.conn.execute("SELECT count(*) FROM pipeline_pending_materials WHERE status IN ('open','running')").fetchone()[0]==0
