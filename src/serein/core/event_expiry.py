"""Local pending-only expiry. No model, evidence, index or host notification."""
import asyncio
from datetime import datetime, timedelta, timezone
import json
import logging

from .event_mailbox import SCOPE, pending, row_for, save_row
from .store import Store, encode, promoted_scene_id

CLOCK = 'mailbox:pending-since:v1'
TTL = timedelta(hours=72)
POLL_SECONDS = 300
WRITE_LIMIT = 50


def enabled(features):
    return features.get('event_to_scene') is True and features.get('event_auto_skip') is True


def _active(store):
    from ..deployment import read_from_store
    return enabled(read_from_store(store)['features'])


def _timestamp(text):
    try:
        value = datetime.fromisoformat(text)
        if value.tzinfo is not None:
            return value.astimezone(timezone.utc)
    except (TypeError, ValueError, OverflowError):
        pass
    return None


def _load(store):
    row = store.conn.execute('SELECT value_json FROM background_state WHERE name=?', (CLOCK,)).fetchone()
    return json.loads(row[0]) if row else {}


def _save(store, clocks):
    store.conn.execute('INSERT INTO background_state(name,value_json) VALUES (?,?) '
                       'ON CONFLICT(name) DO UPDATE SET value_json=excluded.value_json',
                       (CLOCK, encode(clocks)))


def restart_clock(store, key, revision):
    # Called inside the same transaction as an explicit return to pending.
    if _active(store):
        clocks = _load(store)
        clocks[key] = [revision, row_for(store, key)['updated_at']]
        _save(store, clocks)


def transfer_clock(store, predecessor_id, successor_id, revision):
    clocks = _load(store)
    if predecessor_id not in clocks:
        return
    value = clocks.pop(predecessor_id)
    if isinstance(value, list) and len(value) >= 2 and value[0] == revision:
        # A never-selected Event still has queue revision zero. Drop the cached
        # document revision so the next sweep checks access at the new ID.
        clocks[successor_id] = [revision + 1 if revision else 0, value[1]]
    _save(store, clocks)


def _candidates(store):
    # Only project keys + queue state. Re-check current access before removal.
    db = store.conn
    db.create_function('promoted_scene_id', 1, promoted_scene_id)
    return db.execute("""
        SELECT d.id, coalesce(p.revision,0) AS revision, d.revision AS event_revision
        FROM documents d LEFT JOIN personal_records p ON p.scope=? AND p.key=d.id
        WHERE d.kind='event' AND d.lifecycle='active'
          AND (p.key IS NULL OR (p.deleted=0 AND json_extract(p.payload_json,'$.status')='pending'))
          AND NOT EXISTS (SELECT 1 FROM documents s WHERE s.id=promoted_scene_id(d.id))
        ORDER BY d.id
    """, (SCOPE,))


def _plan(store, at):
    prior = _load(store)
    clocks = {}
    due = []
    for item in _candidates(store):
        key, revision = item['id'], item['revision']
        # Queue changes always invalidate a timer. On a new document revision
        # re-evaluate access but don't extend a pending decision just for edits.
        old = prior.get(key)
        since = None
        if isinstance(old, list) and len(old) in (2, 3) and old[0] == revision:
            since = _timestamp(old[1])
        expired = since is not None and at - since >= TTL
        if since is None or len(old) < 3 or old[2] != item['event_revision'] or expired:
            if not pending(store, key):
                continue
        if expired and len(due) < WRITE_LIMIT:
            due.append((key, revision))
        else:
            clocks[key] = [revision, (since or at).isoformat(), item['event_revision']]
    return clocks, due, clocks != prior


def sweep(settings, *, at=None):
    """Run once, retaining no content and no clock for a processed item."""
    if not settings.writable:
        return 0
    at = at or datetime.now(timezone.utc)
    if at.tzinfo is None:
        raise ValueError('A timezone-aware timestamp is required')
    at = at.astimezone(timezone.utc)
    with Store(settings.database, read_only=True) as snapshot:
        snapshot.conn.execute('BEGIN')
        if snapshot.conn.execute('PRAGMA user_version').fetchone()[0] < 9 or not _active(snapshot):
            return 0
        _, due, changed = _plan(snapshot, at)
        if not due and not changed:
            return 0
    # Computations above are hints only. Reload policy and the entire plan after
    # acquiring the write lock, so manual choices and concurrent workers win.
    with Store(settings.database) as store:
        store.conn.execute('PRAGMA busy_timeout=500')
        with store.transaction(immediate=True):
            if not _active(store):
                return 0
            clocks, due, changed = _plan(store, at)
            for key, revision in due:
                row = row_for(store, key)
                value = json.loads(row['payload_json']) if row else {}
                # A compact, revisioned tombstone doubles as the retry receipt.
                # Retain any existing draft. Do not clone the Event body here.
                value.update(status='removed', skip_reason='pending_72h')
                save_row(store, key, value, revision)
            if changed:
                _save(store, clocks)
            return len(due)


async def run(settings):
    log = logging.getLogger(__name__)
    while True:
        delay = POLL_SECONDS
        try:
            count = await asyncio.to_thread(sweep, settings)
            if count:
                log.info('event_mailbox auto_skipped=%d age_hours=72', count)
            if count == WRITE_LIMIT:
                delay = 5
        except Exception as exc:
            log.warning('Event expiry deferred (%s)', type(exc).__name__)
        await asyncio.sleep(delay)
