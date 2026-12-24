"""Single-line, read-only status for the daily MCP check."""
from datetime import datetime, timedelta

from ..core.store import Store
from ..extensions.pipeline import TZ


def _count(n):
    return str(n) if n < 100 else '99+'


def _pipeline(conn, current, has_schedule):
    # A pipeline task can contain a frozen Agent prompt. Project only control
    # fields, and never call work_tasks.status(), which can recover a lease.
    auto = conn.execute("""
        SELECT json_extract(value_json,'$.pipeline.auto_enabled')
        FROM background_state WHERE name='deployment_settings'
    """).fetchone()
    if auto and auto[0] == 0:
        return '自动整理已关闭', False
    work = conn.execute("""
        SELECT json_extract(value_json,'$.status') AS status,
               json_extract(value_json,'$.stop_requested') AS stopped,
               json_extract(value_json,'$.lease_until') AS lease,
               json_extract(value_json,'$.updated_at') AS updated_at,
               json_extract(value_json,'$.next_attempt_at') AS retry_at
        FROM background_state WHERE name='work:pipeline'
    """).fetchone()
    if work:
        state = work['status']
        if work['stopped'] or state == 'paused':
            return '整理已暂停', False
        last = work['retry_at'] or work['updated_at'] or 0
        overdue = 0 < last <= current.timestamp() - 86400
        if state == 'awaiting_agent':
            return '等待 Agent', overdue
        if state == 'running':
            lease = work['lease'] or 0
            if lease >= current.timestamp():
                return '整理进行中', False
            return '整理中断，待自动恢复', 0 < lease <= current.timestamp() - 86400
        if state == 'queued' and not work['retry_at']:
            return '整理排队中', overdue
        if state in ('queued', 'failed', 'interrupted', 'retry_wait', 'needs_repair', 'blocked'):
            return '整理待自动重试', overdue
    if not has_schedule:
        return '整理调度未初始化', False
    if current.hour < 3:
        return '等待03:00结算', False
    row = conn.execute('SELECT completed FROM pipeline_schedule WHERE day=?',
                       (current.date().isoformat(),)).fetchone()
    if row is None:
        # The scheduler only writes a receipt on settlement or a hold.
        last = conn.execute('SELECT MAX(day) FROM pipeline_schedule').fetchone()[0]
        if last and last < (current.date() - timedelta(days=1)).isoformat():
            return '昨日和今日均无结算记录', True
        return '今日暂无结算记录', False
    return ('今日整理已完成' if row[0] else '今日整理尚未完成'), False


def _delayed(conn, cutoff):
    # record_delays tracks only active holds, excluding waits for replies or
    # more rounds. Count in SQLite without returning the issue list to Python.
    return conn.execute("""
        SELECT count(*) FROM background_state AS s, json_each(s.value_json,'$.issues') AS issue
        WHERE s.name='pipeline:recovery'
          AND (json_extract(issue.value,'$.alerted_at') IS NOT NULL
               OR julianday(json_extract(issue.value,'$.since')) <= julianday(?))
    """, (cutoff.isoformat(),)).fetchone()[0]


def _index(conn, cutoff):
    row = conn.execute("""
        SELECT json_extract(value_json,'$.status'), json_extract(value_json,'$.retry_at')
        FROM background_state WHERE name='embedding_index_safety'
    """).fetchone()
    if row and row[0] in ('paused', 'backoff'):
        pending = conn.execute('SELECT count(*) FROM index_outbox').fetchone()[0]
        if pending:
            label = '索引已暂停' if row[0] == 'paused' else '索引待自动重试'
            overdue = row[0] == 'backoff' and 0 < (row[1] or 0) <= cutoff.timestamp()
            return f'{label} {_count(pending)}项', overdue
    return '', False


def system_health(database, *, now=None):
    """Read a single consistent snapshot. Only day-old delays raise attention."""
    current = now.astimezone(TZ) if now is not None else datetime.now(TZ)
    cutoff = current - timedelta(days=1)
    with Store(database, read_only=True) as store, store.transaction():
        conn = store.conn
        tables = {r[0] for r in conn.execute("""
            SELECT name FROM sqlite_master WHERE type='table'
            AND name IN ('pipeline_schedule','background_retries','index_outbox')
        """)}
        pipeline, work_overdue = _pipeline(conn, current, 'pipeline_schedule' in tables)
        paused = pipeline in ('自动整理已关闭', '整理已暂停')
        held = 0 if paused else _delayed(conn, cutoff)
        index, index_overdue = _index(conn, cutoff) if 'index_outbox' in tables else ('', False)
        retries = 0
        if 'background_retries' in tables:
            retries = conn.execute("""
                SELECT count(*) FROM background_retries
                WHERE retry_at > 0 AND retry_at <= ? AND failures > 0 AND reason NOT LIKE 'running:%'
            """, (cutoff.timestamp(),)).fetchone()[0]

    parts = ['Serein']
    if held or retries or work_overdue or index_overdue:
        parts.append('需关注')
    elif pipeline == '今日整理已完成' and not index:
        parts.append('正常')
    parts.append(pipeline + ('（逾期≥24h）' if work_overdue else ''))
    if held:
        parts.append(f'滞留≥24h {_count(held)}项')
    if index:
        parts.append(index + ('（逾期≥24h）' if index_overdue else ''))
    if retries:
        parts.append(f'后台重试逾期≥24h {_count(retries)}项')
    return ' · '.join(parts)
