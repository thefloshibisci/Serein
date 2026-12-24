"""Compact read-only health summary for unattended checks."""
from datetime import datetime
import json
import time
from zoneinfo import ZoneInfo

from ..core.store import Store
from ..deployment import read_from_store


def _exists(conn, name):
    return conn.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name=?", (name,)).fetchone() is not None


def _short_count(value):
    value = int(value or 0)
    return str(value) if value < 100 else '99+'


def system_health(database):
    """Summarize stalled work without reading memory or source text."""
    local_now = datetime.now(ZoneInfo('Asia/Shanghai'))
    with Store(database, read_only=True) as store:
        deployment = read_from_store(store)
        conn = store.conn

        if not deployment['pipeline']['auto_enabled']:
            pipeline = '自动整理已关闭'
        elif _exists(conn, 'pipeline_schedule'):
            row = conn.execute('SELECT completed FROM pipeline_schedule WHERE day=?',
                               (local_now.date().isoformat(),)).fetchone()
            if local_now.hour < 3:
                pipeline = '等待03:00结算'
            elif row and row['completed']:
                pipeline = '今日整理已完成'
            else:
                pipeline = '今日整理尚未完成'
        else:
            pipeline = '整理调度未初始化'

        issues = 0
        row = conn.execute("SELECT value_json FROM background_state WHERE name='pipeline:recovery'").fetchone()
        if row:
            saved = json.loads(row['value_json'])
            issues = len(saved.get('issues', []))

        work_status = ''
        pipeline_running = False
        row = conn.execute("SELECT value_json FROM background_state WHERE name='work:pipeline'").fetchone()
        if row:
            work = json.loads(row['value_json'])
            state = work.get('status', '')
            pipeline_running = state == 'running' and work.get('lease_until', 0) >= time.time()
            if state in ('paused', 'blocked', 'failed', 'interrupted', 'needs_repair', 'awaiting_agent', 'retry_wait'):
                labels = {'paused': '后台已暂停', 'blocked': '后台受阻', 'failed': '后台失败',
                          'interrupted': '后台中断', 'needs_repair': '后台待修复',
                          'awaiting_agent': '等待Agent', 'retry_wait': '后台自动重试'}
                work_status = labels[state]
            elif state == 'running' and work.get('lease_until', 0) < time.time():
                work_status = '后台任务租约已过期'

        if pipeline_running and pipeline == '今日整理尚未完成':
            pipeline = '自动整理进行中'

        index_status = ''
        if _exists(conn, 'index_outbox'):
            pending_index = conn.execute('SELECT count(*) FROM index_outbox').fetchone()[0]
            row = conn.execute("SELECT value_json FROM background_state WHERE name='embedding_index_safety'").fetchone()
            if row and pending_index:
                index = json.loads(row['value_json'])
                if index.get('status') in ('paused', 'backoff', 'running'):
                    index_status = '索引' + str(index['status']) + _short_count(pending_index)

        due_retries = 0
        if _exists(conn, 'background_retries'):
            due_retries = conn.execute('SELECT count(*) FROM background_retries WHERE retry_at<=?',
                                       (time.time(),)).fetchone()[0]

    attention = [item for item in (work_status,
                                   ('整理待处理' + _short_count(issues)) if issues else '',
                                   index_status,
                                   ('自动重试' + _short_count(due_retries)) if due_retries else '',
                                   pipeline if pipeline in ('自动整理已关闭', '整理调度未初始化', '今日整理尚未完成') else '') if item]
    status = '需关注：' + '、'.join(attention) if attention else '正常'
    return f'Serein · {status} · {pipeline}'
