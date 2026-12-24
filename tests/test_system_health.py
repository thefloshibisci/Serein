import hashlib
import json
from datetime import datetime
from zoneinfo import ZoneInfo

from serein.api.system_health import system_health
from serein.core import Store


def test_health_is_compact_and_only_reports_counts(tmp_path):
    database = tmp_path / 'health.db'
    today = datetime.now(ZoneInfo('Asia/Shanghai')).date().isoformat()
    with Store(database) as store:
        store.conn.execute('CREATE TABLE pipeline_schedule(day TEXT PRIMARY KEY, completed INTEGER NOT NULL)')
        store.conn.execute('INSERT INTO pipeline_schedule VALUES (?,1)', (today,))
        store.conn.execute("INSERT INTO index_outbox(document_id) VALUES ('synthetic')")
        store.conn.execute("INSERT INTO background_state VALUES ('embedding_index_safety',?)",
                           (json.dumps({'status': 'paused', 'reason': 'private diagnostic text'}),))
        store.conn.execute("INSERT INTO background_state VALUES ('work:pipeline',?)",
                           (json.dumps({'status': 'awaiting_agent', 'error': 'private task text'}),))
        store.conn.execute("INSERT INTO background_state VALUES ('pipeline:recovery',?)",
                           (json.dumps({'issues': [{'id': index, 'originals': 9,
                                                  'reason': 'private source text'} for index in range(180)]}),))
        store.conn.execute('CREATE TABLE background_retries(task_key TEXT, retry_at REAL)')
        store.conn.executemany('INSERT INTO background_retries VALUES (?,0)',
                               [(f'private-task-{index}',) for index in range(180)])

    before = hashlib.sha256(database.read_bytes()).digest()
    result = system_health(database)
    after = hashlib.sha256(database.read_bytes()).digest()

    assert result == 'Serein · 需关注：等待Agent、整理待处理99+、索引paused1、自动重试99+ · 今日整理已完成'
    assert len(result) < 120
    assert 'private' not in result
    assert before == after


def test_health_marks_unfinished_schedule_and_expired_lease(tmp_path):
    database = tmp_path / 'health.db'
    with Store(database) as store:
        store.conn.execute('CREATE TABLE pipeline_schedule(day TEXT PRIMARY KEY, completed INTEGER NOT NULL)')
        store.conn.execute("INSERT INTO background_state VALUES ('work:pipeline',?)",
                           (json.dumps({'status': 'running', 'lease_until': 1}),))

    result = system_health(database)
    assert '后台任务租约已过期' in result
    assert '今日整理尚未完成' in result
    assert len(result) < 120


def test_health_is_available_only_on_writable_mcp(tmp_path):
    import asyncio
    from serein.application import Application
    from serein.api.mcp import create_server
    from serein.config import Settings

    database = tmp_path / 'health.db'
    with Store(database):
        pass
    live = create_server(Application(Settings(database, writable=True)))
    readonly = create_server(Application(Settings(database, writable=False)))
    assert 'system_health' in {tool.name for tool in asyncio.run(live.list_tools())}
    assert 'system_health' not in {tool.name for tool in asyncio.run(readonly.list_tools())}
