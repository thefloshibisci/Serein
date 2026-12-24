"""Synthetic reproduction of the 88,420-character Router failure report."""
import asyncio
import json
from functools import partial

import httpx
import pytest

from serein.compat.raw_archive import raw_archive
from serein.core.store import Store, now
from serein.deployment import save_settings
from serein.extensions import pipeline as p
from test_pipeline_batch_recovery import short_output
from test_public_features import settings


def configure(settings, *, daytime=False):
    save_settings(settings.database, {
        'models': [{'id': 'synthetic', 'model': 'synthetic', 'base_url': 'https://synthetic.invalid/v1', 'api_key': 'synthetic'}],
        'assignments': {role: 'synthetic' for role in p.ROLES},
        'features': {'pipeline_agent': False},
        'upstream': {'writer_enabled': False},
        'pipeline': {'execution_mode': 'api', 'max_prompt_chars': 200000},
    })
    count = 10 if daytime else 2
    size, extra = divmod(88420, count)
    raw_archive(settings).ingest([
        {'source_event_id': str(i), 'session_id': 'router-report',
         'role': 'user' if i % 2 == 0 else 'assistant', 'text': 'x' * (size + (i < extra)),
         'created_at': f'2025-01-01T00:{i:02}:00Z'} for i in range(count)
    ], source='synthetic')


def transport(settings, monkeypatch, handler):
    # Exercise the real API request/HTTP error path without any network traffic.
    native = httpx.AsyncClient
    def reply(request):
        assert request.url.host == 'synthetic.invalid'
        with Store(settings.database, read_only=True) as store:
            row = store.conn.execute('SELECT request_json FROM pipeline_jobs ORDER BY rowid DESC LIMIT 1').fetchone()
        return handler(request, json.loads(row[0]))
    monkeypatch.setattr(httpx, 'AsyncClient', partial(native, transport=httpx.MockTransport(reply)))


def invalid_response(request, frozen, kind):
    if kind == 'http400':
        return httpx.Response(400, json={'error': {'message': 'synthetic rejected request'}}, request=request)
    if kind == 'json':
        text = '{malformed' + ' ' * 3010
    else:
        output = short_output('track_router', frozen)
        if kind == 'coverage':
            output['message_assignments'].pop()
        else:
            item = output['message_assignments'][0]
            item['context_track_refs'] = [item['primary_track_ref']]
        text = json.dumps(output)
    return httpx.Response(200, json={'choices': [{'message': {'content': text}}]}, request=request)


@pytest.mark.parametrize(('kind','expected_calls'), [('json',3), ('coverage',3), ('context',3), ('http400',1)])
def test_router_stops_and_retains_originals(settings, monkeypatch, kind, expected_calls):
    configure(settings)
    calls = []
    def reply(request, frozen):
        calls.append(frozen['role'])
        return invalid_response(request, frozen, kind)
    transport(settings, monkeypatch, reply)
    for _ in range(3):
        try:
            result = asyncio.run(p.advance(settings.database, include_recent=True))
        except (ValueError, httpx.HTTPError):
            continue
        if result['status'] == 'retained':
            break
    assert calls == ['track_router'] * expected_calls
    for _ in range(10):
        assert asyncio.run(p.advance(settings.database, include_recent=True))['status'] == 'current'
    assert len(calls) == expected_calls
    with Store(settings.database, read_only=True) as store:
        assert store.conn.execute('SELECT count(*) FROM pipeline_attempts').fetchone()[0] == expected_calls
        assert store.conn.execute('SELECT count(*) FROM fact_events').fetchone()[0] == 0
        assert store.conn.execute('SELECT count(*) FROM raw_processing').fetchone()[0] == 0
        assert store.conn.execute('SELECT sum(length(text)) FROM raw_events').fetchone()[0] == 88420
        assert store.conn.execute("SELECT count(*) FROM pipeline_pending_materials WHERE status='open'").fetchone()[0] == 1


def test_mixed_errors_share_one_budget_instead_of_restarting_per_error_type(settings, monkeypatch):
    configure(settings)
    kinds = ['json', 'coverage', 'context', 'http400']
    calls = []
    def reply(request, frozen):
        kind = kinds[min(len(calls), 3)]
        calls.append(kind)
        return invalid_response(request, frozen, kind)
    transport(settings, monkeypatch, reply)
    assert asyncio.run(p.advance(settings.database, include_recent=True))['status'] == 'retained'
    for _ in range(10):
        asyncio.run(p.scheduled_advance(settings.database))
    assert calls == ['json', 'coverage', 'context']


@pytest.mark.parametrize('role',['track_router','event_curator','event_writer'])
def test_explicit_resume_after_rejected_correction_uses_new_model(settings,monkeypatch,role):
    configure(settings)
    calls=[]
    def reply(request,frozen):
        body=json.loads(request.content)
        calls.append((frozen['role'],body['model'],sum(len(m['content']) for m in body['messages'])))
        if frozen['role']==role and body['model']=='synthetic':
            kind='json' if sum(r==role for r,_,_ in calls)==1 else 'http400'
            return invalid_response(request,frozen,kind)
        return httpx.Response(200,json={'choices':[{'message':{'content':json.dumps(short_output(frozen['role'],frozen))}}]})
    transport(settings,monkeypatch,reply)
    result=asyncio.run(p.advance(settings.database,include_recent=True))
    assert result['status']=='retained'
    rejected=[(model,size) for stage,model,size in calls if stage==role]
    assert len(rejected)==2 and rejected[1][1]>rejected[0][1]
    with Store(settings.database,read_only=True) as store:
        item=p.pending_materials.entries(store.conn)[0]
        job_id=result['job_id']
        history=store.conn.execute('SELECT model,prompt_chars FROM pipeline_attempts WHERE job_id=? ORDER BY id',(job_id,)).fetchall()
        assert [tuple(row) for row in history]==rejected
    save_settings(settings.database,{'models':[{'id':'synthetic','model':'replacement','base_url':'https://synthetic.invalid/v1'}]})
    before=len(calls)
    assert asyncio.run(p.advance(settings.database,include_recent=True))['status']=='current'
    assert len(calls)==before
    p.pending_materials.resume(settings.database,item['id'])
    assert asyncio.run(p.advance(settings.database,include_recent=True))['events']==1
    assert calls[before][:2]==(role,'replacement')


def test_daytime_router_http400_retries_only_when_due(settings, monkeypatch):
    configure(settings, daytime=True)
    calls = []
    def reply(request, frozen):
        calls.append(frozen['role'])
        if len(calls)==1:
            return invalid_response(request, frozen, 'http400')
        return httpx.Response(200,json={'choices':[{'message':{'content':json.dumps(short_output(frozen['role'],frozen))}}]})
    transport(settings, monkeypatch, reply)
    for _ in range(12):
        asyncio.run(p.flush_routes(settings.database))
    assert len(calls) == 1
    with Store(settings.database) as store:
        assert store.conn.execute('SELECT count(*) FROM pipeline_batches').fetchone()[0] == 1
        assert store.conn.execute("SELECT count(*) FROM pipeline_pending_materials WHERE status='open'").fetchone()[0] == 1
        store.conn.execute("UPDATE pipeline_batches SET result_json=json_set(result_json,'$.next_retry_at','2000-01-01T00:00:00+00:00') WHERE status='retry_wait'")
    asyncio.run(p.flush_routes(settings.database))
    assert len(calls)>1
    with Store(settings.database, read_only=True) as store:
        assert store.conn.execute("SELECT count(*) FROM pipeline_batches WHERE status='routed'").fetchone()[0]==1
        assert store.conn.execute("SELECT count(*) FROM pipeline_pending_materials WHERE status='open'").fetchone()[0]==0


def test_api_event_writer_works_without_agent_or_narrative_api_writer(settings, monkeypatch):
    configure(settings)
    calls = []
    def reply(request, frozen):
        calls.append(frozen['role'])
        return httpx.Response(200, json={'choices': [{'message': {'content': json.dumps(short_output(frozen['role'], frozen))}}]}, request=request)
    transport(settings, monkeypatch, reply)
    result = asyncio.run(p.advance(settings.database, include_recent=True))
    assert result['events'] == 1 and result['processed_originals'] == 2
    assert calls == ['track_router', 'event_curator', 'event_writer']


def test_old_2274_attempt_records_do_not_grant_unlimited_new_retries(settings, monkeypatch):
    configure(settings)
    p.initialize(settings.database)
    batch = p.new_batch(settings.database, True)
    calls = []
    def reply(request, frozen):
        calls.append(frozen['role'])
        return invalid_response(request, frozen, 'http400')
    transport(settings, monkeypatch, reply)
    # Seed the old diagnostic history, leaving the current failure counter absent.
    key = batch['id'] + ':track_router:0'
    with Store(settings.database) as store:
        store.conn.executemany('INSERT INTO pipeline_attempts(job_id,attempt,created_at,output_text,error) VALUES (?,?,?,?,?)',
            [(key, number, now(), '', 'Upstream returned HTTP 400') for number in range(1, 2275)])
    for _ in range(8):
        try:
            asyncio.run(p.advance(settings.database, include_recent=True))
        except ValueError:
            pass
    assert len(calls) == 1
    with Store(settings.database, read_only=True) as store:
        assert store.conn.execute('SELECT count(*) FROM pipeline_attempts').fetchone()[0] == 2275
        assert {row[0] for row in store.conn.execute('SELECT DISTINCT job_id FROM pipeline_attempts')} == {key}
        assert store.conn.execute('SELECT max(attempt) FROM pipeline_attempts').fetchone()[0] == 2275


@pytest.mark.parametrize('stage', ['track_router','event_curator','event_writer'])
def test_temporary_http_limit_waits_then_reuses_all_completed_jobs(settings, monkeypatch, stage):
    from datetime import datetime, timezone
    configure(settings)
    calls = []
    def reply(request, frozen):
        role = frozen['role']
        calls.append(role)
        if role == stage and calls.count(role) <= 4:
            return httpx.Response(429, headers={'Retry-After':'1500'}, request=request)
        content = json.dumps(short_output(role, frozen))
        return httpx.Response(200, json={'choices':[{'message':{'content':content}}]}, request=request)
    transport(settings, monkeypatch, reply)
    ids = set()
    for attempt in range(4):
        before = datetime.now(timezone.utc)
        wait = asyncio.run(p.advance(settings.database, include_recent=True))
        assert wait['status'] == 'retry_wait', wait
        ids.add((wait['batch_id'], wait['job_id']))
        assert (datetime.fromisoformat(wait['next_retry_at']) - before).total_seconds() >= 1500
        previous = list(calls)
        asyncio.run(p.advance(settings.database, include_recent=True))
        assert calls == previous
        with Store(settings.database) as store:
            reserved,=store.conn.execute('SELECT batch_id,status FROM pipeline_pending_materials')
            assert tuple(reserved)==(wait['batch_id'],'open')
            store.conn.execute("UPDATE pipeline_batches SET result_json=json_set(result_json,'$.next_retry_at',"
                               "'2000-01-01T00:00:00+00:00') WHERE status='retry_wait'")
    result = asyncio.run(p.advance(settings.database, include_recent=True))
    assert result['events'] == 1 and len(ids) == 1
    assert calls.count(stage) == 5
    assert all(calls.count(role) == 1 for role in set(calls) - {stage})
    with Store(settings.database, read_only=True) as store:
        assert store.conn.execute('SELECT count(*) FROM fact_events').fetchone()[0] == 1
        assert store.conn.execute('SELECT count(*) FROM raw_processing').fetchone()[0] == 2


@pytest.mark.parametrize('stage', ['track_router','event_curator','event_writer'])
def test_scheduled_retry_wait_uses_the_deadline_and_resumes_without_manual_recovery(settings, monkeypatch, stage):
    from datetime import datetime, timedelta, timezone
    class Clock(datetime):
        value = datetime(2026, 10, 10, 4, 5, tzinfo=p.TZ)
        @classmethod
        def now(cls, tz=None):
            return cls.value.astimezone(tz or timezone.utc)
    configure(settings)
    save_settings(settings.database, {'pipeline': {'auto_enabled': True}})
    monkeypatch.setattr(p, 'datetime', Clock)
    calls = []
    def reply(request, frozen):
        role = frozen['role']
        calls.append(role)
        if role == stage and calls.count(role) == 1:
            return httpx.Response(429, headers={'Retry-After': '1500'}, request=request)
        return httpx.Response(200, json={'choices': [{'message': {
            'content': json.dumps(short_output(role, frozen))}}]}, request=request)
    transport(settings, monkeypatch, reply)
    waiting = asyncio.run(p.scheduled_advance(settings.database))
    assert waiting['status'] == 'retry_wait', waiting
    failed_job = waiting['job_id']
    assert datetime.fromisoformat(waiting['next_retry_at']) == Clock.value + timedelta(seconds=1500)
    first_calls = list(calls)
    Clock.value += timedelta(seconds=1499)
    asyncio.run(p.scheduled_advance(settings.database))
    assert calls == first_calls
    Clock.value += timedelta(seconds=1)
    completed = asyncio.run(p.scheduled_advance(settings.database))
    assert completed['events'] == 1, completed
    assert calls.count(stage) == 2
    assert all(calls.count(role) == 1 for role in set(calls) - {stage})
    with Store(settings.database, read_only=True) as store:
        assert store.conn.execute('SELECT count(*) FROM fact_events').fetchone()[0] == 1
        assert store.conn.execute('SELECT count(*) FROM raw_processing').fetchone()[0] == 2
        job_ids = [item[0] for item in store.conn.execute(
            'SELECT id FROM pipeline_jobs WHERE batch_id=? AND json_extract(request_json,\'$.role\')=?',
            (waiting['batch_id'], stage))]
        assert job_ids == [failed_job]


def test_route_only_recovers_from_429_on_later_flush(settings, monkeypatch):
    configure(settings, daytime=True)
    calls = []
    def reply(request, frozen):
        calls.append(frozen['role'])
        if len(calls) == 1:
            return httpx.Response(429, request=request)
        content = json.dumps(short_output(frozen['role'], frozen))
        return httpx.Response(200, json={'choices':[{'message':{'content':content}}]}, request=request)
    transport(settings, monkeypatch, reply)
    for _ in range(2):
        asyncio.run(p.flush_routes(settings.database))
    assert calls == ['track_router']
    with Store(settings.database) as store:
        result = store.conn.execute("UPDATE pipeline_batches SET result_json=json_set(result_json,'$.next_retry_at',"
                                    "'2000-01-01T00:00:00+00:00') WHERE status='retry_wait' AND id LIKE 'route:%'")
        assert result.rowcount == 1
    asyncio.run(p.flush_routes(settings.database))
    with Store(settings.database, read_only=True) as store:
        assert store.conn.execute("SELECT count(*) FROM pipeline_batches WHERE status='routed'").fetchone()[0] == 1
        assert store.conn.execute('SELECT count(*) FROM raw_processing').fetchone()[0] == 0
        assert store.conn.execute("SELECT count(*) FROM pipeline_pending_materials WHERE status='resolved_routing'").fetchone()[0] == 1


@pytest.mark.parametrize('failed_writer',[1,2])
def test_rate_limit_in_one_isolated_group_keeps_settled_sibling(settings,failed_writer):
    from test_pipeline_pending import isolation_inputs, isolation_output
    from serein.model_runtime import UpstreamError
    isolation_inputs(settings)
    calls = []
    async def run(role, request):
        calls.append(role)
        if role == 'event_writer' and calls.count(role) == failed_writer:
            raise UpstreamError(httpx.Response(429))
        return isolation_output(role, request)
    def advance():
        return asyncio.run(p.advance(settings.database, include_recent=True, runner=run))
    waiting = advance()
    assert waiting['status'] == 'retry_wait' and waiting['waiting_child']
    before = list(calls)
    advance()
    assert calls == before
    with Store(settings.database) as store:
        assert store.conn.execute('SELECT count(*) FROM fact_events').fetchone()[0] == 1
        store.conn.execute("UPDATE pipeline_batches SET result_json=json_set(result_json,'$.next_retry_at',"
                           "'2000-01-01T00:00:00+00:00') WHERE status='retry_wait'")
    assert advance()['events'] == 2
    assert calls[len(before):] == ['event_writer']


@pytest.mark.parametrize('header,expected_seconds', [
    ('120', 300),
    ('1500', 1500),
    ('Thu, 01 Jan 2026 01:00:00 GMT', 3600),
    ('Thu, 01 Jan 2026 09:00:00 +0800', 3600),
    ('Wed, 31 Dec 2025 23:59:59 GMT', 300),
    ('not-a-date', 300),
    ('-1', 300),
    ('', 300),
])
def test_retry_after_seconds_dates_and_invalid_hints(settings, monkeypatch, header, expected_seconds):
    from datetime import datetime, timezone
    from serein.model_runtime import UpstreamError
    class Clock(datetime):
        @classmethod
        def now(cls, tz=None):
            return cls(2026, 1, 1, tzinfo=timezone.utc).astimezone(tz or timezone.utc)
    monkeypatch.setattr(p, 'datetime', Clock)
    p.initialize(settings.database)
    batch = {'id': 'synthetic-retry-date', 'input_json': json.dumps({'scope': 'synthetic'})}
    with Store(settings.database) as store:
        store.conn.execute('INSERT INTO pipeline_batches(id,scope,input_json) VALUES (?,?,?)',
                           (batch['id'], 'synthetic', batch['input_json']))
    with pytest.raises(p.PausedBatch):
        p.fail_stage(settings.database, batch, 'synthetic-job',
            UpstreamError(httpx.Response(429, headers={'Retry-After': header})))
    with Store(settings.database, read_only=True) as store:
        row = store.conn.execute('SELECT status,result_json FROM pipeline_batches WHERE id=?', (batch['id'],)).fetchone()
        assert row['status'] == 'retry_wait'
        due = datetime.fromisoformat(json.loads(row['result_json'])['next_retry_at'])
        assert (due - Clock.now(timezone.utc)).total_seconds() == expected_seconds


@pytest.mark.parametrize('boundary', ['parent_earlier', 'child_earlier', 'crash_before_parent_update'])
def test_isolated_retry_parent_and_child_deadlines(settings, monkeypatch, boundary):
    from datetime import datetime, timedelta, timezone
    from test_pipeline_pending import isolation_inputs, isolation_output
    from serein.model_runtime import UpstreamError
    from serein.extensions import pipeline_groups
    class Clock(datetime):
        value = datetime(2026, 10, 10, 4, 5, tzinfo=p.TZ)
        @classmethod
        def now(cls, tz=None):
            return cls.value.astimezone(tz or timezone.utc)
    monkeypatch.setattr(p, 'datetime', Clock)
    monkeypatch.setattr(pipeline_groups, 'now', lambda: Clock.now(timezone.utc).isoformat())
    isolation_inputs(settings)
    calls = []
    async def run(role, request):
        calls.append(role)
        if role == 'event_writer' and calls.count(role) == 2:
            raise UpstreamError(httpx.Response(429))
        return isolation_output(role, request)
    def advance():
        return asyncio.run(p.advance(settings.database, include_recent=True, runner=run))
    waiting = advance()
    assert waiting['status'] == 'retry_wait'
    parent, child = waiting['batch_id'], waiting['waiting_child']
    first_calls = list(calls)
    early, late = Clock.value + timedelta(minutes=5), Clock.value + timedelta(minutes=10)
    with Store(settings.database) as store:
        deadlines = {parent: late, child: early} if boundary == 'child_earlier' else {parent: early, child: late}
        for key, due in deadlines.items():
            store.conn.execute("UPDATE pipeline_batches SET result_json=json_set(result_json,'$.next_retry_at',?) WHERE id=?",
                               (due.isoformat(), key))
        if boundary == 'crash_before_parent_update':
            store.conn.execute("UPDATE pipeline_batches SET status='pending',result_json=NULL WHERE id=?", (parent,))
    advance()
    assert calls == first_calls
    Clock.value = early
    advance()
    assert calls == first_calls, 'Neither an early parent nor child may run work before both scheduling conditions pass'
    Clock.value = late
    assert advance()['events'] == 2
    assert calls[len(first_calls):] == ['event_writer'], 'Settled sibling and successful stages remain reused'
    with Store(settings.database, read_only=True) as store:
        assert store.conn.execute('SELECT count(*) FROM fact_events').fetchone()[0] == 2
        assert store.conn.execute('SELECT count(*) FROM raw_processing').fetchone()[0] == 4
