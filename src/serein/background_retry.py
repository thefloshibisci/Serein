"""Persistent per-item retry timing shared by background projections."""
import time
import math
from datetime import timezone
from uuid import uuid4
from email.utils import parsedate_to_datetime


def retry_delay(attempts, error=None):
    delay = min(21600, 60 * 2 ** min(max(int(attempts) - 1, 0), 9))
    supplied = getattr(error, 'retry_after', None)
    if supplied is None:
        response = getattr(error, 'response', None)
        supplied = response.headers.get('Retry-After') if response is not None else None
    if supplied is not None:
        try:
            seconds = float(supplied)
            if math.isfinite(seconds):
                delay = max(delay, seconds)
        except (TypeError, ValueError):
            try:
                target = parsedate_to_datetime(str(supplied))
                if target.tzinfo is None:
                    target = target.replace(tzinfo=timezone.utc)
                delay = max(delay, target.timestamp() - time.time())
            except (TypeError, ValueError, OverflowError):
                pass
    return float(delay)


def initialize(conn):
    conn.execute('''CREATE TABLE IF NOT EXISTS background_retries (
        task_key TEXT PRIMARY KEY, signature TEXT NOT NULL, failures INTEGER NOT NULL,
        retry_at REAL NOT NULL, reason TEXT NOT NULL DEFAULT '')''')


def ready(conn, key, signature=''):
    row = conn.execute('SELECT signature,retry_at FROM background_retries WHERE task_key=?', (key,)).fetchone()
    return row is None or row[0] != signature or row[1] <= time.time()


def claim(conn, key, signature='', *, lease_seconds=600):
    if not ready(conn, key, signature):
        return False
    token = 'running:' + uuid4().hex
    conn.execute('''INSERT INTO background_retries VALUES (?,?,0,?,?)
        ON CONFLICT(task_key) DO UPDATE SET signature=excluded.signature,
        failures=CASE WHEN background_retries.signature=excluded.signature THEN background_retries.failures ELSE 0 END,
        retry_at=excluded.retry_at,reason=excluded.reason''', (key, signature, time.time() + lease_seconds, token))
    return token


def owns(conn, key, token):
    return conn.execute('SELECT 1 FROM background_retries WHERE task_key=? AND reason=?',
                        (key, token)).fetchone() is not None


def failed(conn, key, signature='', error=None):
    row = conn.execute('SELECT signature,failures FROM background_retries WHERE task_key=?', (key,)).fetchone()
    failures = (row[1] if row and row[0] == signature else 0) + 1
    retry_at = time.time() + retry_delay(failures, error)
    conn.execute('INSERT OR REPLACE INTO background_retries VALUES (?,?,?,?,?)',
                 (key, signature, failures, retry_at, type(error).__name__ if error else 'interrupted'))
    return retry_at


def succeeded(conn, key, signature=''):
    conn.execute('DELETE FROM background_retries WHERE task_key=? AND signature=?', (key, signature))
