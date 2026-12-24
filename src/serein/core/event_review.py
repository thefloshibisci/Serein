"""Bounded assistant views. The interactive dashboard keeps its own full reader."""
import base64
from datetime import date
import json

from .event_mailbox import SCOPE, mutate, pending, require_autonomy, row_for
from .feelings import access_status
from .store import Conflict, Store, digest, encode, promoted_scene_id, ordered_sources
from ..recall.dates import _source_time

MAX_BATCH = 50
REVIEW_CHARS = 14000
PAGE_CHARS = 6000


def _page_token(scope, *position):
    return base64.urlsafe_b64encode(encode([scope, *position]).encode()).decode()


def _cursor_fields(cursor):
    try:
        if not isinstance(cursor, str) or len(cursor) > 2048:
            raise ValueError
        data = json.loads(base64.b64decode(cursor, altchars=b'-_', validate=True))
        if not isinstance(data, list):
            raise ValueError
        return data
    except (ValueError, TypeError, RecursionError):
        raise ValueError('Invalid or stale cursor; restart this view') from None


def _position(cursor, scope, types):
    try:
        data = _cursor_fields(cursor)
        if (len(data) != 1 + len(types) or data[0] != scope
                or any(type(x) is not t for x, t in zip(data[1:], types))):
            raise ValueError
        return data[1:]
    except (ValueError, TypeError, RecursionError):
        raise ValueError('Invalid or stale cursor; restart this view') from None


def _day(value):
    if isinstance(value, str) and len(value) == 10:
        try:
            if date.fromisoformat(value).isoformat() == value:
                return value
        except ValueError:
            pass
    return ''


def _bounds(meta, created_at):
    # Occurrence is distinct from generation/import time. Do not round UTC
    # timestamps to seconds with SQLite (23:59:59.9999 may cross midnight).
    start = _day(meta.get('local_date')) or _source_time(meta.get('source_started_at'))[:10]
    end = _day(meta.get('local_end_date')) or _source_time(meta.get('source_ended_at'))[:10]
    if not (start or end):
        fallback = _day(meta.get('date')) or _source_time(created_at)[:10]
        return fallback, fallback
    return start or end, max(start, end)


def _enabled(store):
    from ..deployment import read_from_store
    if not read_from_store(store)['features']['event_to_scene']:
        raise ValueError('Event to Scene promotion is disabled')


def _active(store, doc):
    return (doc and doc['kind'] == 'event' and doc['lifecycle'] == 'active'
            and access_status(store, doc) == 'available')


def _title(doc):
    title = doc['title']
    return title if len(title) <= 120 else title[:119] + '…'


def titles(database, *, day='', approved=False, limit=50, cursor=None, offset=0):
    if not isinstance(day, str) or day and (approved or not _day(day)):
        raise ValueError('Expected a local date YYYY-MM-DD')
    if (type(limit) is not int or not 1 <= limit <= MAX_BATCH or type(offset) is not int
            or offset < 0 or (offset and cursor is not None)):
        raise ValueError('Invalid pagination; use limit 1..50 and a cursor or offset')
    scope = day or ('approved' if approved else 'pending')
    where = ["d.kind='event'", "d.lifecycle='active'"]
    args = []
    join = ''
    if not day:
        join = ' LEFT JOIN personal_records p ON p.scope=? AND p.key=d.id'
        where += ["coalesce(json_extract(p.payload_json,'$.status'),'pending')=?",
                  'NOT EXISTS (SELECT 1 FROM documents s WHERE s.id=promoted_scene_id(d.id))']
        args += [SCOPE, scope]
    else:
        # Diary mode reads the active Event timeline regardless of inbox status.
        # Selecting, skipping and promoting never alter that timeline.
        join = ' JOIN revisions r ON r.document_id=d.id AND r.number=d.revision'
        where.append('on_day(r.metadata_json, d.created_at)')
    if cursor is not None:
        where.append('(d.created_at,d.id) > (?,?)')
        args.extend(_position(cursor, scope, (str, str)))
    sql = ('SELECT d.id,d.created_at FROM documents d' + join + ' WHERE '
           + ' AND '.join(where) + ' ORDER BY d.created_at,d.id')
    with Store(database, read_only=True) as store:
        store.conn.execute('BEGIN')
        _enabled(store) if approved else require_autonomy(store)
        store.conn.create_function('promoted_scene_id', 1, promoted_scene_id)
        if day:
            def on_day(metadata, stored):
                lo, hi = _bounds(json.loads(metadata), stored)
                return lo <= day <= hi
            store.conn.create_function('on_day', 2, on_day)
        items = []
        more = False
        last = None
        for row in store.conn.execute(sql, args):
            doc = store.read(row['id'])
            if not _active(store, doc):
                continue
            if offset:
                offset -= 1
                continue
            if len(items) == limit:
                more = True
                break
            item = {'event_id': row['id'], 'title': _title(doc)}
            if approved:
                item['candidate_id'] = row['id']
            items.append(item)
            last = (row['created_at'], row['id'])
        return {'items': items, 'has_more': more,
                'next_cursor': _page_token(scope, *last) if more else None}


def _candidate(store, key):
    if not isinstance(key, str) or not key.strip() or len(key) > 512:
        raise ValueError('Invalid Event ID')
    if not pending(store, key):
        raise Conflict('Candidate unavailable; refresh the list')
    doc = store.read(key)
    row = row_for(store, key)
    queue = row['revision'] if row else 0
    # The Event is authored by this system. The current revision is used by
    # the write transaction itself; it is not a code the model has to copy.
    return doc, queue


def _review_page(items, cursor):
    return {'items': items, 'has_more': cursor is not None, 'next_cursor': cursor}


def _fits(items, cursor, max_chars):
    # Budget the actual single MCP JSON representation, including the cursor,
    # escaping and indentation, not raw body length.
    return len(json.dumps(_review_page(items, cursor), ensure_ascii=False, indent=2)) <= max_chars


def _segment_stamp(scope, position, offset, doc, queue):
    # Consistency marker only. Do not put a pending decision code into a cursor.
    return digest(encode(['part-v1', scope, position, offset, doc['revision'],
                          doc['body_sha256'], doc['title'], queue]))[:24]


def _split_page(item, body, offset, scope, position, doc, queue, max_chars):
    # Only called on an empty page when even the final form doesn't fit.
    # A partial page must leave at least one character for the final segment.
    lo, hi = 1, min(max_chars, len(body) - offset - 1)
    best = None
    while lo <= hi:
        count = (lo + hi) // 2
        end = offset + count
        stamp = _segment_stamp(scope, position, end, doc, queue)
        cursor = _page_token(scope, position, end, stamp)
        part = {**item, 'body': body[offset:end], 'body_offset': offset,
                'body_chars': len(body), 'body_complete': False}
        if _fits([part], cursor, max_chars):
            best = _review_page([part], cursor)
            lo = count + 1
        else:
            hi = count - 1
    if best is None:
        raise ValueError('Event metadata exceeds the response budget')
    return best


def inspect_batch(database, event_ids, *, day='', cursor=None, max_chars=REVIEW_CHARS):
    if type(max_chars) is not int or not 1 <= max_chars <= REVIEW_CHARS:
        raise ValueError(f'Expected max_chars in 1..{REVIEW_CHARS}')
    if not isinstance(day, str) or day and not _day(day):
        raise ValueError('Expected a local date YYYY-MM-DD')
    if (not isinstance(event_ids, list) or not 1 <= len(event_ids) <= MAX_BATCH
            or not all(isinstance(key, str) and key.strip() and len(key) <= 512 for key in event_ids)
            or len(set(event_ids)) != len(event_ids)):
        raise ValueError('Pass 1..50 distinct Event IDs')
    scope = digest(encode(['inspect-v3', day, event_ids]))[:24]
    first, offset, stamp = (0, 0, '') if cursor is None else _position(cursor, scope, (int, int, str))
    if not 0 <= first < len(event_ids) or offset < 0 or bool(offset) != bool(stamp):
        raise ValueError('Invalid review cursor')
    with Store(database, read_only=True) as store:
        store.conn.execute('BEGIN')
        require_autonomy(store)
        items = []
        for position in range(first, len(event_ids)):
            key = event_ids[position]
            following = (_page_token(scope, position + 1, 0, '')
                         if position + 1 < len(event_ids) else None)
            doc = store.read(key)
            eligible = _active(store, doc) if day else pending(store, key)
            if eligible:
                start, end = _bounds(doc['metadata'], doc['created_at'])
                eligible = not day or start <= day <= end
            if not eligible:
                missing = {'event_id': key, 'status': 'unavailable'}
                if not _fits([*items, missing], following, max_chars):
                    if not items:
                        raise ValueError('Event metadata exceeds the response budget')
                    return _review_page(items, _page_token(scope, position, 0, ''))
                items.append(missing)
                offset = 0
                continue
            row = None if day else row_for(store, key)
            queue = None if day else row['revision'] if row else 0
            body = doc['body_md']
            if offset and (offset >= len(body) or stamp != _segment_stamp(scope, position, offset, doc, queue)):
                offset = 0
                restarted = True
            else:
                restarted = False
            item = {'event_id': key, 'date': start, 'title': _title(doc)}
            if restarted:
                item['restarted'] = True
            if not day:
                item.update(event_revision=doc['revision'], queue_revision=queue)
            if end != start:
                item['end_date'] = end
            # Prefer an intact Event on the next page over chopping it into
            # the space left by earlier Events. Do not serialize a giant tail.
            if len(body) - offset <= max_chars:
                final = {**item, 'body': body[offset:]}
                if offset:
                    final.update(body_offset=offset, body_chars=len(body), body_complete=True)
                if _fits([*items, final], following, max_chars):
                    items.append(final)
                    offset = 0
                    continue
            if items:
                return _review_page(items, _page_token(scope, position, 0, ''))
            return _split_page(item, body, offset, scope, position, doc, queue, max_chars)
        return _review_page(items, None)


def decide_batch(store, request):
    """Apply independent choices. One bad candidate must not roll back the rest."""
    require_autonomy(store)
    choices = request.get('decisions')
    if not isinstance(choices, list) or not 1 <= len(choices) <= MAX_BATCH:
        raise ValueError('Expected 1..50 explicit decisions')
    seen = set()
    items = []
    for choice in choices:
        if (not isinstance(choice, dict) or set(choice) != {'event_id', 'decision'}
                or choice['decision'] not in ('keep', 'skip')):
            raise ValueError('Malformed decision')
        key = choice['event_id']
        if not isinstance(key, str) or not key.strip() or len(key) > 512:
            raise ValueError('Invalid Event ID')
        if key in seen:
            raise ValueError('Duplicate Event ID')
        seen.add(key)
        savepoint = 'event_choice_' + str(len(items))
        store.conn.execute('SAVEPOINT ' + savepoint)
        try:
            existing = row_for(store, key)
            if existing is not None and _active(store, store.read(key)):
                current_value = json.loads(existing['payload_json'])
                current_status = current_value.get('status')
                if ((choice['decision'] == 'keep' and current_status == 'approved') or
                        (choice['decision'] == 'skip' and current_status == 'removed')):
                    items.append({'event_id': key, 'status': current_status,
                                  'queue_revision': existing['revision']})
                    continue
            doc, queue = _candidate(store, key)
            data = {'event_id': key, 'expected_revision': doc['revision'],
                    'expected_queue_revision': queue, 'autonomous': True}
            out = mutate(store, data, 'select' if choice['decision'] == 'keep' else 'remove')
            items.append({'event_id': key, 'status': out['status'],
                          'queue_revision': out['queue_revision']})
        except Conflict as error:
            store.conn.execute('ROLLBACK TO ' + savepoint)
            items.append({'event_id': key, 'status': 'failed',
                          'error': str(error)[:300]})
        finally:
            store.conn.execute('RELEASE ' + savepoint)
    return {'items': items}


def _selected_state(store, key):
    """Load originals only for an explicit detail read."""
    _enabled(store)
    doc = store.read(key)
    row = row_for(store, key)
    saved = json.loads(row['payload_json']) if row else {}
    if (not _active(store, doc) or saved.get('status') != 'approved'
            or store.read(promoted_scene_id(key))):
        raise Conflict('Only an available selected Event can be read')
    evidence = []
    for source in store.conn.execute('''
        SELECT b.id AS binding_id,b.source_id,b.metadata_json AS binding_metadata,
               s.content,s.content_sha256,s.metadata_json AS source_metadata
        FROM evidence_bindings b JOIN sources s ON s.id=b.source_id
        WHERE b.document_id=? AND b.active=1 ORDER BY b.rowid
    ''', (key,)):
        # Source metadata exists even when a new binding has no copied metadata.
        # Match Reader ordering, treating empty binding fields as absent.
        meta = json.loads(source['source_metadata'])
        meta.update({k:v for k,v in json.loads(source['binding_metadata']).items()
                     if v is not None and v != ''})
        evidence.append({'binding_id': source['binding_id'], 'source_id': source['source_id'],
                         'content': source['content'], 'content_sha256': source['content_sha256'],
                         'metadata': meta,
                         **{k:meta.get(k) for k in ('created_at','source_system','session_id','message_id')}})
    evidence = ordered_sources(store.conn, evidence)
    return doc, row, saved, evidence


def _parts(doc, saved, evidence):
    # Collapse duplicate fields, never identical utterances from different turns.
    yield {'part': 'title', 'text': doc['title']}
    yield {'part': 'body', 'text': doc['body_md']}
    draft = saved.get('draft') or {}
    for field in ('title', 'body_md'):
        if draft.get(field) and draft[field] != doc[field]:
            yield {'part': 'draft_' + field, 'text': draft[field]}
    if draft.get('cues'):
        yield {'part': 'draft_cues', 'text': encode(draft['cues'])}
    for i, source in enumerate(evidence, 1):
        meta = source['metadata']
        yield {'part': 'evidence', 'number': i, 'role': str(meta.get('role') or 'unknown')[:32],
               'time': str(meta.get('created_at') or meta.get('timestamp') or meta.get('occurred_at') or '')[:48],
               'text': source['content']}


def read_selected(database, key, cursor=None):
    with Store(database, read_only=True) as store:
        store.conn.execute('BEGIN')
        doc, row, saved, evidence = _selected_state(store, key)
        page_scope = digest(encode(['selected-pages-v4', key]))[:24]
        # Prose and original attribution define a detail view. Draft-only and
        # queue changes leave that view stable so saving never forces a reread.
        parts = list(_parts(doc, saved, evidence))
        source_parts = (part for part in parts if part['part'] == 'evidence')
        view_stamp = digest(encode([doc['title'], doc['body_sha256'], [
            [source['binding_id'], source['content_sha256'], part['role'], part['time']]
            for source, part in zip(evidence, source_parts)]]))[:32]
        # Locate a specific part, not an array index. Saving a draft inserts
        # fields before the originals and must not shift a later page.
        def anchor(part):
            if part['part'] == 'evidence':
                source = evidence[part['number'] - 1]
                return digest(encode(['source', source['binding_id'], source['content_sha256']]))[:32]
            return digest(encode([part['part'], part['text']]))[:32]

        start = offset = 0
        restarted = False
        if cursor is not None:
            # Older cursors have no view version. Accept their shape and start
            # from current text instead of joining an unverifiable old page.
            types = (str, int) if len(_cursor_fields(cursor)) == 3 else (str, int, str)
            fields = _position(cursor, page_scope, types)
            target, offset = fields[:2]
            if offset < 0:
                raise ValueError('Invalid review cursor')
            same_view = len(fields) == 3 and fields[2] == view_stamp
            start = next((i for i, part in enumerate(parts) if anchor(part) == target), -1) if same_view else -1
            if start < 0 or offset >= max(1, len(parts[start]['text'])):
                start = offset = 0
                restarted = True
        header = {'event_id': key, 'event_revision': doc['revision'], 'queue_revision': row['revision'],
                  'draft_stale': saved.get('draft_event_revision', doc['revision']) != doc['revision'],
                  'evidence_count': len(evidence)}
        if restarted:
            header['restarted'] = True
        page, total = [], 0
        i = start
        result = None
        while i < len(parts) and len(page) < 32:
            text = parts[i]['text']
            count = min(len(text) - offset, PAGE_CHARS - total)
            if count == 0 and len(text) > offset:
                break

            def payload(take):
                end = offset + take
                next_i, next_offset = (i, end) if end < len(text) else (i + 1, 0)
                more = next_i < len(parts)
                part = {**parts[i], 'text': text[offset:end], **({'offset': offset} if offset else {})}
                return {**header, 'parts': [*page, part], 'has_more': more,
                        'next_cursor': _page_token(page_scope, anchor(parts[next_i]), next_offset, view_stamp) if more else None}

            candidate = payload(count)
            if len(json.dumps(candidate, ensure_ascii=False, indent=2)) > REVIEW_CHARS:
                lo, hi = 1, count - 1
                candidate = None
                while lo <= hi:
                    take = (lo + hi) // 2
                    attempted = payload(take)
                    if len(json.dumps(attempted, ensure_ascii=False, indent=2)) <= REVIEW_CHARS:
                        candidate, count = attempted, take
                        lo = take + 1
                    else:
                        hi = take - 1
                if candidate is None:
                    break
            result = candidate
            consumed = len(result['parts'][-1]['text'])
            page = result['parts']
            total += consumed
            offset += consumed
            if offset < len(text):
                break
            i += 1
            offset = 0
        if result is None:
            raise ValueError('Selected Event metadata exceeds the response budget')
        return result
