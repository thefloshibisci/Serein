import asyncio
from datetime import datetime, timedelta, timezone
import hashlib
import json
import sqlite3

import pytest

from serein import background_retry
from serein.api.system_health import system_health
from serein.core import Store

MORNING = datetime.fromisoformat('2026-12-24T06:00:00+08:00')
CUTOFF = MORNING - timedelta(days=1)


def _save(conn, name, **data):
    conn.execute('INSERT OR REPLACE INTO background_state VALUES (?,?)', (name, json.dumps(data)))


@pytest.fixture
def database(tmp_path):
    path = tmp_path / 'health.db'
    with Store(path) as store:
        store.conn.execute('CREATE TABLE pipeline_schedule(day TEXT PRIMARY KEY, completed INTEGER NOT NULL)')
    return path


def test_schedule_receipts_follow_the_settlement_clock(database):
    assert system_health(database, now=MORNING.replace(hour=2, minute=59)) == 'Serein · 等待03:00结算'
    assert system_health(database, now=MORNING.replace(hour=3)) == 'Serein · 今日暂无结算记录'
    with Store(database) as store:
        store.conn.execute("INSERT INTO pipeline_schedule VALUES ('2026-12-23',1)")
    assert system_health(database, now=MORNING) == 'Serein · 今日暂无结算记录'
    with Store(database) as store:
        store.conn.execute("INSERT INTO pipeline_schedule VALUES ('2026-12-24',0)")
    assert system_health(database, now=MORNING) == 'Serein · 今日整理尚未完成'
    with Store(database) as store:
        store.conn.execute('UPDATE pipeline_schedule SET completed=1')
    assert system_health(database, now=MORNING.astimezone(timezone.utc)) == 'Serein · 正常 · 今日整理已完成'


def test_uninitialized_or_disabled_does_not_claim_success(tmp_path):
    path = tmp_path / 'empty.db'
    with Store(path):
        pass
    assert system_health(path, now=MORNING) == 'Serein · 整理调度未初始化'
    with Store(path) as store:
        _save(store.conn, 'deployment_settings', pipeline={'auto_enabled': False})
        _save(store.conn, 'work:pipeline', status='failed')
    assert system_health(path, now=MORNING) == 'Serein · 自动整理已关闭'


@pytest.mark.parametrize(('work', 'summary'), [
    ({'status': 'running', 'lease_until': MORNING.timestamp() + 60}, '整理进行中'),
    ({'status': 'running', 'lease_until': MORNING.timestamp() - 1}, '整理中断，待自动恢复'),
    ({'status': 'running', 'lease_until': CUTOFF.timestamp()}, '需关注 · 整理中断，待自动恢复（逾期≥24h）'),
    ({'status': 'running', 'stop_requested': True}, '整理已暂停'),
    ({'status': 'paused'}, '整理已暂停'),
    ({'status': 'awaiting_agent'}, '等待 Agent'),
    ({'status': 'queued'}, '整理排队中'),
    ({'status': 'queued', 'next_attempt_at': MORNING.timestamp() + 60}, '整理待自动重试'),
    ({'status': 'blocked'}, '整理待自动重试'),
    ({'status': 'retry_wait'}, '整理待自动重试'),
    ({'status': 'needs_repair'}, '整理待自动重试'),
    ({'status': 'interrupted'}, '整理待自动重试'),
    ({'status': 'failed', 'next_attempt_at': CUTOFF.timestamp() + 1}, '整理待自动重试'),
])
def test_task_state_is_distinct_and_only_stale_work_alerts(database, work, summary):
    with Store(database) as store:
        _save(store.conn, 'work:pipeline', **work, error='private task text')
    assert system_health(database, now=MORNING) == 'Serein · ' + summary


@pytest.mark.parametrize(('state', 'retry', 'expected'), [
    ('running', None, '正常 · 今日整理已完成'),
    ('paused', None, '今日整理已完成 · 索引已暂停 1项'),
    ('backoff', MORNING.timestamp() + 300, '今日整理已完成 · 索引待自动重试 1项'),
    ('backoff', CUTOFF.timestamp(), '需关注 · 今日整理已完成 · 索引待自动重试 1项（逾期≥24h）'),
])
def test_index_does_not_turn_ordinary_activity_into_an_alert(database, state, retry, expected):
    with Store(database) as store:
        store.conn.execute("INSERT INTO pipeline_schedule VALUES ('2026-12-24',1)")
        _save(store.conn, 'embedding_index_safety', status=state, retry_at=retry, reason='private')
    assert system_health(database, now=MORNING) == 'Serein · 正常 · 今日整理已完成'
    with Store(database) as store:
        store.conn.execute("INSERT INTO index_outbox(document_id) VALUES ('private')")
    assert system_health(database, now=MORNING) == 'Serein · ' + expected


def test_only_day_old_holds_and_overdue_failures_count(database):
    with Store(database) as store:
        _save(store.conn, 'pipeline:recovery', issues=[
            {'since': (CUTOFF + timedelta(seconds=1)).isoformat()}, {'since': None},
            {'since': CUTOFF.isoformat()}, {'alerted_at': MORNING.isoformat()}])
        background_retry.initialize(store.conn)
        store.conn.executemany('INSERT INTO background_retries VALUES (?,?,?,?,?)', [
            ('future', '', 1, MORNING.timestamp() + 1, 'error'),
            ('due', '', 1, MORNING.timestamp() - 1, 'error'),
            ('claimed', '', 1, CUTOFF.timestamp(), 'running:secret'),
            ('no failure', '', 0, CUTOFF.timestamp(), ''),
            ('overdue', '', 1, CUTOFF.timestamp(), 'error')])
    assert system_health(database, now=MORNING) == (
        'Serein · 需关注 · 今日暂无结算记录 · 滞留≥24h 2项 · 后台重试逾期≥24h 1项')


def test_health_is_compact_and_only_reports_counts(database):
    with Store(database) as store:
        _save(store.conn, 'work:pipeline', status='awaiting_agent', result={'request': 'private prompt'})
        _save(store.conn, 'pipeline:recovery', issues=[
            {'id': i, 'since': CUTOFF.isoformat(), 'reason': 'private source text'} for i in range(180)])
        _save(store.conn, 'embedding_index_safety', status='paused', reason='private diagnostic text')
        store.conn.executemany('INSERT INTO index_outbox(document_id) VALUES (?)',
                               [(f'private-{i}',) for i in range(180)])
        background_retry.initialize(store.conn)
        store.conn.executemany("INSERT INTO background_retries VALUES (?,'',1,?,'error')",
                               [(f'private-task-{i}', CUTOFF.timestamp()) for i in range(180)])
    before = hashlib.sha256(database.read_bytes()).digest()
    result = system_health(database, now=MORNING)
    assert result == 'Serein · 需关注 · 等待 Agent · 滞留≥24h 99+项 · 索引已暂停 99+项 · 后台重试逾期≥24h 99+项'
    assert len(result) < 100 and 'private' not in result
    assert hashlib.sha256(database.read_bytes()).digest() == before


@pytest.mark.parametrize('private', [False, True])
def test_mcp_first_call_is_one_read_only_text_even_with_memos(database, monkeypatch, private):
    types = pytest.importorskip('mcp.types')
    from serein.application import Application
    from serein.api.mcp import create_server
    from serein.config import Settings

    with Store(database) as store:
        _save(store.conn, 'deployment_settings', features={'memos': True, 'pipeline_agent': True})
        _save(store.conn, 'work:pipeline', status='awaiting_agent', result={'request': 'private prompt'})
    before = database.read_bytes()
    connect = sqlite3.connect
    statements = []

    def readonly(path, *args, **kwargs):
        assert kwargs.get('uri') and path.endswith('?mode=ro')
        conn = connect(path, *args, **kwargs)
        conn.set_trace_callback(statements.append)
        return conn

    monkeypatch.setattr(sqlite3, 'connect', readonly)
    server = create_server(Application(Settings(database, writable=True, mcp_tools=['system_health'])),
                           private=private)
    # A cold MCP request may populate the SDK tool cache via tools/list first.
    request = types.CallToolRequest(method='tools/call', params=types.CallToolRequestParams(name='system_health'))
    invoke = server._mcp_server.request_handlers[types.CallToolRequest]
    result = asyncio.run(invoke(request)).root
    assert not result.isError and result.structuredContent is None
    assert [(item.type, item.text) for item in result.content] == [('text', 'Serein · 等待 Agent')]
    tools = asyncio.run(server.list_tools())
    assert [tool.name for tool in tools] == ['system_health']
    assert tools[0].annotations.readOnlyHint and not tools[0].inputSchema['properties']
    assert database.read_bytes() == before
    assert any('json_each' in sql for sql in statements)
    assert not any('SELECT value_json FROM background_state' in sql and 'deployment_settings' not in sql
                   for sql in statements)


@pytest.mark.parametrize(('writable', 'selected', 'allowed'), [
    (True, None, True), (True, ['read_memory'], False), (True, [], False),
    (False, None, False), (False, ['system_health'], False),
])
def test_health_only_on_live_mcp_and_obeys_allowlist(database, writable, selected, allowed):
    pytest.importorskip('mcp')
    from serein.application import Application
    from serein.api.mcp import create_server
    from serein.config import Settings

    server = create_server(Application(Settings(database, writable=writable, mcp_tools=selected)))
    assert ('system_health' in {tool.name for tool in asyncio.run(server.list_tools())}) is allowed
    if not allowed:
        with pytest.raises(Exception, match='Unknown tool'):
            asyncio.run(server.call_tool('system_health', {}))


def test_health_distinguishes_a_missed_day_from_a_first_run(database):
    with Store(database) as store:
        store.conn.execute("INSERT INTO pipeline_schedule VALUES ('2026-12-22',1)")
    assert system_health(database, now=MORNING) == 'Serein · 需关注 · 昨日和今日均无结算记录（逾期≥24h）'
    with Store(database) as store:
        _save(store.conn, 'work:pipeline', status='awaiting_agent', updated_at=CUTOFF.timestamp())
    assert system_health(database, now=MORNING) == 'Serein · 需关注 · 等待 Agent（逾期≥24h）'
    with Store(database) as store:
        _save(store.conn, 'work:pipeline', status='paused', updated_at=CUTOFF.timestamp())
    assert system_health(database, now=MORNING) == 'Serein · 整理已暂停'
