"""Optional conversation context; disabled features do not instantiate their stores."""
import json
import asyncio
import logging
import time
from uuid import uuid4
from datetime import datetime, timedelta
from zoneinfo import ZoneInfo
from .deployment import read_settings, task_model, feature_enabled
from .core.store import Store, digest, encode
from .chat_context import ClientContext
from . import reply_selection


def persona_engine(database, task, state):
    from .compat.persona_engine import PersonaStateEngine
    from .model_runtime import TaskClient
    engine = PersonaStateEngine({'serein_database':database,'identity':state['identity'],
        'persona':{'enabled':task=='persona','conflict_nudge_enabled':task=='anti_retreat'}})
    engine.client = TaskClient(database,'persona')
    return engine


def conversation_turns(messages):
    """Adapt chat messages to the evaluator's user_text / assistant_text pairs."""
    context=ClientContext()
    turns=[]
    user=''
    for item in messages:
        if item.get('role')=='user':
            user=context._strip_external_context_from_user_text(context._coerce_message_text(item.get('content')))
        elif item.get('role')=='assistant' and not item.get('tool_calls'):
            answer=context._coerce_message_text(item.get('content'))
            if user and answer:
                turns.append({'user_text':user,'assistant_text':answer})
                user=''
    return turns[-8:]


def _round(conn, window_id):
    return conn.execute("SELECT COALESCE(MAX(CAST(value_json AS INTEGER)),0) FROM background_state "
                        "WHERE name IN (?,?)", ('feature_round:'+window_id, 'memo_round:'+window_id)).fetchone()[0]


def current_round(database, window_id):
    with Store(database, read_only=True) as store:
        return _round(store.conn, window_id)


def next_persona_round(conn):
    row = conn.execute("SELECT value_json FROM background_state WHERE name='persona_gateway_round'").fetchone()
    if row:
        return int(row[0]) + 1
    # Seed from pre-shared gateway windows only once.
    return conn.execute("SELECT COALESCE(MAX(CAST(value_json AS INTEGER)),0)+1 FROM background_state "
                        "WHERE name GLOB 'feature_round:*' OR name GLOB 'memo_round:*'").fetchone()[0]


def persona_due(conn, round_id):
    from .compat.persona_engine import DEFAULT_EVALUATION_INTERVAL
    return round_id % DEFAULT_EVALUATION_INTERVAL == 0 or bool(conn.execute(
        "SELECT 1 FROM background_state WHERE name='persona_gateway_pending'").fetchone())


def evaluation_enabled(state):
    from .deployment import task_model_from_settings
    try:
        return bool(task_model_from_settings(state, 'persona'))
    except ValueError:
        return False  # The assigned model may have been removed.


def retreat_due(saved, round_id, stamp):
    return (saved.get('running_until', 0) <= stamp and saved.get('checked_round', -1) < round_id
            and saved.get('pending', {}).get('round', 0) <= round_id
            and (saved.get('last_round') is None or
                 (round_id + 1 - saved['last_round'] >= 6 and stamp - saved['last_at'] >= 600)))


def morning_dream(database, state, at=None):
    stamp = (at or datetime.now(ZoneInfo(state['clock']['timezone']))).astimezone(ZoneInfo(state['clock']['timezone']))
    if stamp.hour < 4:
        return '', {}
    day = stamp.date().isoformat()
    with Store(database, read_only=True) as store:
        saved = store.conn.execute("SELECT value_json FROM background_state WHERE name='dream_morning_day'").fetchone()
        if saved and json.loads(saved[0]) == day:
            return '', {}
        rows = store.conn.execute("SELECT * FROM historical_works WHERE kind='dream' AND id NOT IN (SELECT document_id FROM deletions)").fetchall()
    candidates = []
    for row in rows:
        meta = json.loads(row['metadata_json'])
        try:
            generated = datetime.fromisoformat(meta.get('generated_at', '').replace('Z','+00:00'))
            if generated.tzinfo is None:
                continue
        except (ValueError, TypeError):
            continue
        if not meta.get('surfaced') and stamp - timedelta(hours=24) <= generated <= stamp:
            candidates.append((generated, row['id'], row['body_md']))
    receipt = {'dream_morning_day':day}
    if not candidates:
        return '', receipt
    generated, key, body = max(candidates)
    receipt['dream_id'] = key
    receipt['dream_version'] = digest(body)
    return f'晨间梦境（想象内容，不是事实记忆） · {generated.isoformat()} · {key}\n{body}', receipt


async def prepare(database, window_id, query, messages, *, turn_id=''):
    return prepare_context(database, window_id, query, read_settings(database), turn_id=turn_id)


def prepare_context(database, window_id, query, state, *, companion_receipt_id="", budget=None, turn_id=""):
    """Choose complete blocks before claiming them. Oversize items leave room for smaller ones."""
    from .hook_companion import claim_dream, utf16_units
    features = state['features']
    parts = []
    receipt = {'memo_ids': [], 'companion_ids': []}
    with Store(database, read_only=True) as store:
        prior = reply_selection.current(store.conn, window_id, turn_id)
        repeat = prior and prior['feature_round']
        receipt['round'] = repeat or _round(store.conn, window_id)+1
    if turn_id:
        receipt.update(turn_id=turn_id, issued=time.time_ns())
    if repeat and prior['persona_round']:
        receipt['persona_round'] = prior['persona_round']
    if companion_receipt_id:
        receipt['companion_receipt_id'] = companion_receipt_id
    else:
        receipt['user_query'] = query

    def fits(key, text):
        return budget is None or (utf16_units(key) <= 250 and
                                  utf16_units('\n\n'.join([*parts, text])) <= budget)

    if features['dream_morning']:
        try:
            text, dream = morning_dream(database, state)
            if text:
                key = 'dream:' + dream['dream_id']
                if fits(key, text) and (not companion_receipt_id or
                                        claim_dream(database, dream['dream_id'], companion_receipt_id)):
                    parts.append(text)
                    receipt.update(dream)
                    receipt['companion_ids'].append(key)
            elif not companion_receipt_id:
                receipt.update(dream)
        except Exception as error:
            logging.getLogger(__name__).warning('Morning dream unavailable: %s', type(error).__name__)

    if features['memos']:
        from .compat.memo_store import ReminderStore
        def render(items):
            return '备忘 · 留给未来的话（原文资料）：\n'+json.dumps(
                [{'memo_id':item['id'],'title':item['title'],'content':item['content']} for item in items],
                ensure_ascii=False)
        try:
            memos = ReminderStore({'serein_database':database})
            def memo_fits(chosen, item):
                return fits('memo:'+item['id'], render([*chosen, item]))
            due = memos.due(session_id=window_id, channels=['gateway','session'], round_id=receipt['round'],
                            fits=memo_fits if companion_receipt_id else None)
            if companion_receipt_id and due:
                due = memos.claim_due(due, companion_receipt_id)
            if due:
                parts.append(render(due))
                receipt['memo_ids'] = [item['id'] for item in due]
                receipt['memo_versions'] = {item['id']: digest(encode(item)) for item in due}
                receipt['companion_ids'].extend('memo:'+item['id'] for item in due)
        except Exception as error:
            logging.getLogger(__name__).warning('Memo unavailable: %s', type(error).__name__)

    if features['anti_retreat']:
        with Store(database, read_only=True) as store:
            row = store.conn.execute('SELECT value_json FROM background_state WHERE name=?',
                                     ('anti_retreat:'+window_id,)).fetchone()
        saved = json.loads(row[0]) if row else {}
        if repeat and saved.get('checked_round') == repeat:
            saved.update(checked_round=repeat-1, running_until=0, pending={})
        pending = saved.get('pending', {})
        remaining = int(pending.get('created_at', 0) + 600 - time.time())
        if (pending.get('round') == receipt['round'] and remaining > 0
                and pending.get('nudge') and fits('anti_retreat:'+pending['id'], pending['nudge'])):
            if companion_receipt_id:
                receipt['anti_retreat_start_utf16'] = utf16_units('\n\n'.join(parts))
                receipt['companion_ttl_seconds'] = remaining
            parts.append(pending['nudge'])
            receipt['anti_retreat_id'] = pending['id']
            receipt['companion_ids'].append('anti_retreat:'+pending['id'])
        if companion_receipt_id:
            receipt['retreat_due'] = not receipt.get('anti_retreat_id') and retreat_due(saved, receipt['round'], time.time())
    return '\n\n'.join(parts), receipt


def delivered(database, window_id, receipt, delivered_ids=None):
    from .deployment import read_from_store
    with Store(database) as store, store.transaction(immediate=True):
        if receipt.get('delivered'):
            return
        features = read_from_store(store)['features']
        apply_delivery(store, window_id, receipt, features, delivered_ids=delivered_ids)
        receipt['delivered'] = True


def apply_delivery(store, window_id, receipt, features, delivered_ids=None):
    """Count completed turns inside the caller's transaction, even when preparation overlapped."""
    conn = store.conn
    branch = receipt.get('branch')
    prior = reply_selection.current(conn, *branch[:2]) if branch else None
    if prior and not reply_selection.selected(conn, branch):
        receipt['superseded'] = True
        return set()
    repeat = prior and prior['feature_round']
    round_id = receipt['round'] = repeat or _round(conn, window_id) + 1
    token = receipt.get('companion_receipt_id')
    consumed = set()

    def included(key):
        return delivered_ids is None or key in delivered_ids

    if features.get('memos') and receipt.get('memo_ids'):
        from .compat.memo_store import ReminderStore
        memos = ReminderStore({'serein_database':store.path}, initialize=False)
        for key in receipt['memo_ids']:
            if included('memo:'+key) and memos.mark_in_transaction(
                    conn, key, round_id, expected_version=receipt.get('memo_versions', {}).get(key),
                    expected_claim_receipt_id=token) is not None:
                consumed.add('memo:'+key)

    day = receipt.get('dream_morning_day')
    key = receipt.get('dream_id')
    if day and features.get('dream_morning') and included('dream:'+str(key)):
        saved = conn.execute("SELECT value_json FROM background_state WHERE name='dream_morning_day'").fetchone()
        if not saved or json.loads(saved[0]) < day:
            if key:
                from .compat.dreams import Dreams
                from .core.store import now
                row = conn.execute("SELECT * FROM historical_works WHERE id=? AND kind='dream' "
                    "AND id NOT IN (SELECT document_id FROM deletions)", (key,)).fetchone()
                owned = not token or conn.execute("SELECT 1 FROM companion_dream_claims "
                    "WHERE dream_id=? AND receipt_id=? AND expires_at>?", (key,token,time.time())).fetchone()
                if row and owned and row['body_sha256'] == receipt.get('dream_version', row['body_sha256']):
                    meta = json.loads(row['metadata_json'])
                    if not meta.get('surfaced'):
                        meta.update(surfaced=True, surfaced_at=now())
                        Dreams.save_record(store, meta, row['body_md'])
                        Dreams.log_event(store,'surfaced',{'dream_id':key,'generated_at':meta.get('generated_at'),
                                                          'surfaced_at':meta['surfaced_at'],'reason':'morning'})
                        consumed.add('dream:'+key)
            if not key or 'dream:'+key in consumed:
                conn.execute('INSERT OR REPLACE INTO background_state VALUES (?,?)', ('dream_morning_day',encode(day)))

    signal = receipt.get('anti_retreat_id')
    if signal and features.get('anti_retreat') and included('anti_retreat:'+signal):
        name = 'anti_retreat:'+window_id
        row = conn.execute('SELECT value_json FROM background_state WHERE name=?', (name,)).fetchone()
        saved = json.loads(row[0]) if row else {}
        pending = saved.get('pending', {})
        # TTL controls presentation. A delayed confirmation can settle the
        # precise issued signal if it has not been superseded by another turn.
        if pending.get('id') == signal and pending.get('round') == round_id:
            saved.update(last_round=round_id, last_at=time.time(), pending={})
            conn.execute('UPDATE background_state SET value_json=? WHERE name=?', (encode(saved), name))
            consumed.add('anti_retreat:'+signal)
    if features.get('persona') and prior and prior['persona_round']:
        receipt['persona_round'] = prior['persona_round']
    elif features.get('persona'):
        receipt['persona_round'] = next_persona_round(conn)
        conn.execute('INSERT OR REPLACE INTO background_state VALUES (?,?)',
                     ('persona_gateway_round', encode(receipt['persona_round'])))
        if not token:
            from .compat.persona_engine import DEFAULT_EVALUATION_INTERVAL
            if receipt['persona_round'] % DEFAULT_EVALUATION_INTERVAL == 0:
                conn.execute("DELETE FROM background_state WHERE name='persona_gateway_pending'")
    if prior:
        conn.execute('UPDATE reply_turns SET feature_round=?, persona_round=coalesce(persona_round,?) '
                     'WHERE window_id=? AND turn_id=?', (round_id,receipt.get('persona_round'),*branch[:2]))
    if not repeat:
        conn.execute('INSERT OR REPLACE INTO background_state VALUES (?,?)', ('feature_round:'+window_id,encode(round_id)))
    return consumed


async def after_reply(database, window_id, query, message, messages, round_id=None, recalled_ids=None, *, persona_round=None, allowed=None, branch=None):
    state = read_settings(database)
    if allowed is not None:
        for name in ("persona", "anti_retreat"):
            state["features"][name] = state["features"][name] and allowed[name]
    async def evaluate_persona():
        engine=persona_engine(database,'persona',state)
        if allowed is not None or persona_round is None or persona_round % engine.evaluation_interval_rounds == 0:
            session = engine.shared_gateway_session()
            await engine.update_from_exchange(session,query,message,
                recalled_memory_ids=recalled_ids or [],recent_conversation_turns=conversation_turns(messages), branch=branch)
    tasks=[]
    if task_model(database,'persona'):
        if state['features']['persona']:tasks.append(evaluate_persona())
        if state['features']['anti_retreat']:
            tasks.append(evaluate_retreat(database,window_id,query,message,messages,round_id or current_round(database,window_id),state,branch=branch))
    for result in await asyncio.gather(*tasks,return_exceptions=True):
        if isinstance(result,Exception):
            logging.getLogger(__name__).warning('Post-reply evaluation failed: %s',type(result).__name__)


async def evaluate_retreat(database,window_id,query,message,messages,round_id,state,*,branch=None):
    """One async detector per window; a signal is usable only on the following turn."""
    key='anti_retreat:'+window_id;token=uuid4().hex;stamp=time.time()
    with Store(database) as store,store.transaction(immediate=True):
        row=store.conn.execute('SELECT value_json FROM background_state WHERE name=?',(key,)).fetchone()
        saved=json.loads(row[0]) if row else {}
        if not reply_selection.selected(store.conn, branch) or not retreat_due(saved, round_id, stamp):return
        saved.update(token=token,running_until=stamp+120,checked_round=round_id,pending={})
        store.conn.execute('INSERT INTO background_state VALUES (?,?) ON CONFLICT(name) DO UPDATE SET value_json=excluded.value_json',(key,encode(saved)))
    try:
        engine=persona_engine(database,'anti_retreat',state)
        history=[*conversation_turns(messages),{'user_text':query,'assistant_text':message}][-8:]
        result=await asyncio.wait_for(engine.detect_conflict_nudge(query,history),90)
        enabled=feature_enabled(database,'anti_retreat')
        next_round=current_round(database,window_id)+1
        with Store(database) as store,store.transaction(immediate=True):
            row=store.conn.execute('SELECT value_json FROM background_state WHERE name=?',(key,)).fetchone()
            saved=json.loads(row[0]) if row else {}
            if saved.get('token')==token and reply_selection.selected(store.conn, branch):
                if enabled and next_round==round_id+1 and result.get('triggered'):
                    saved['pending']={'id':token,'round':round_id+1,'nudge':result['nudge'].replace('这一轮可能','上一轮可能',1),'created_at':time.time()}
                saved['running_until']=0
                store.conn.execute('UPDATE background_state SET value_json=? WHERE name=?',(encode(saved),key))
    finally:
        with Store(database) as store,store.transaction(immediate=True):
            store.conn.execute("UPDATE background_state SET value_json=json_set(value_json,'$.running_until',0) WHERE name=? AND json_extract(value_json,'$.token')=?",(key,token))


async def uploaded_persona(database, raw_id):
    """OrangeChat live uploads arrive one message at a time, in archive order."""
    state = read_settings(database)
    if not state['features']['persona'] or not task_model(database, 'persona'):
        return
    with Store(database) as store, store.transaction(immediate=True):
        row = store.conn.execute('SELECT session_id, conversation_id, metadata_json FROM raw_events WHERE id=?', (raw_id,)).fetchone()
        if not row or not row['session_id'].startswith('orangechat:'):
            return
        window = row['session_id']
        meta = json.loads(row['metadata_json'])
        turn = meta.get('turn_id')
        branch = (window,turn,meta.get('message_id')) if turn and meta.get('message_id') else None
        if not reply_selection.selected(store.conn,branch):
            return
        cutoff = raw_id
        if branch:
            user = store.conn.execute("SELECT id FROM raw_events WHERE source='orangechat' AND session_id=? "
                "AND source_event_id=? AND role='user'",(window,window+':'+turn)).fetchone()
            if user:
                cutoff = user[0]
        history = store.conn.execute('''SELECT role,text AS content FROM raw_events
            WHERE source='orangechat' AND session_id=? AND conversation_id=? AND (id<=? OR id=?)
            AND id NOT IN (SELECT raw_id FROM superseded_replies) ORDER BY id DESC LIMIT 18''', (window, row['conversation_id'], cutoff, raw_id)).fetchall()
        if len(history) < 2 or history[1]['role'] != 'user':
            return
        turns = conversation_turns([dict(r) for r in reversed(history)])
        if not turns or turns[-1]['assistant_text'] != history[0]['content']:
            return
        key = 'orangechat_persona_round:' + window
        prior = reply_selection.current(store.conn,window,turn)
        n = prior and prior['upload_round']
        if not n:
            n = store.conn.execute('''INSERT INTO background_state(name,value_json) VALUES (?, '1')
                ON CONFLICT(name) DO UPDATE SET value_json=CAST(value_json AS INTEGER)+1
                RETURNING value_json''', (key,)).fetchone()[0]
            if prior:
                store.conn.execute("UPDATE reply_turns SET upload_round=? WHERE window_id=? AND turn_id=?",
                                   (n,window,turn))
    engine = persona_engine(database, 'persona', state)
    if int(n) % engine.evaluation_interval_rounds == 0:
        await engine.update_from_exchange(window, turns[-1]['user_text'], turns[-1]['assistant_text'],
                                          recent_conversation_turns=turns, branch=branch)
