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


def current_round(database, window_id):
    with Store(database) as store:
        row=store.conn.execute('SELECT value_json FROM background_state WHERE name=?',('feature_round:'+window_id,)).fetchone()
        if row is None:
            row=store.conn.execute('SELECT value_json FROM background_state WHERE name=?',('memo_round:'+window_id,)).fetchone()
    return json.loads(row[0]) if row else 0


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
    return f'晨间梦境（想象内容，不是事实记忆） · {generated.isoformat()} · {key}\n{body}', receipt


async def prepare(database, window_id, query, messages):
    return prepare_context(database, window_id, query, read_settings(database))


def prepare_context(database, window_id, query, state, *, companion_receipt_id=""):
    features = state['features']
    parts, receipt = [], {'memo_ids':[],'round':current_round(database,window_id)+1,'user_query':query}
    receipt['companion_receipt_id'] = companion_receipt_id
    if features['dream_morning']:
        text, dream_receipt = morning_dream(database, state)
        if text and companion_receipt_id and dream_receipt.get('dream_id'):
            from .hook_companion import claim_dream
            if not claim_dream(database, dream_receipt['dream_id'], companion_receipt_id):
                text, dream_receipt = '', {'dream_morning_day': dream_receipt.get('dream_morning_day', '')}
        if text: parts.append(text)
        receipt.update(dream_receipt)
        if receipt.get('dream_id'):
            receipt.setdefault('companion_ids', []).append('dream:' + str(receipt['dream_id']))
    if features['memos']:
        from .compat.memo_store import ReminderStore
        memos = ReminderStore({'serein_database':database})
        due = memos.due(session_id=window_id,channels=['gateway','session'],round_id=receipt['round'])
        if companion_receipt_id:
            due = memos.claim_due(due, companion_receipt_id)
        receipt['memo_ids'] = [item['id'] for item in due]
        receipt['memo_versions'] = {item['id']: digest(encode(item)) for item in due}
        receipt.setdefault('companion_ids', []).extend('memo:' + str(item['id']) for item in due)
        if due:
            parts.append('备忘 · 留给未来的话（原文资料）：\n'+json.dumps(
                [{'memo_id':item['id'],'title':item['title'],'content':item['content']} for item in due],ensure_ascii=False))
    if features['anti_retreat']:
        with Store(database,read_only=True) as store:
            row=store.conn.execute('SELECT value_json FROM background_state WHERE name=?',('anti_retreat:'+window_id,)).fetchone()
        pending=json.loads(row[0]).get('pending',{}) if row else {}
        if pending.get('round')==receipt['round'] and time.time()-pending.get('created_at',0)<600:
            parts.append(pending['nudge'])
            receipt['anti_retreat_id']=pending['id']
            receipt.setdefault('companion_ids', []).append('anti_retreat:' + str(pending['id']))
    return '\n\n'.join(part for part in parts if part), receipt


def delivered(database, window_id, receipt, delivered_ids=None):
    features = read_settings(database)['features']
    with Store(database) as store, store.transaction(immediate=True):
        apply_delivery(store, window_id, receipt, features, delivered_ids=delivered_ids)


def apply_delivery(store, window_id, receipt, features, delivered_ids=None):
    """Caller owns the write transaction; companion IDs limit which blocks are consumed."""
    delivered = None if delivered_ids is None else {str(item) for item in delivered_ids}
    consumed = set()
    if features['memos'] and receipt.get('memo_ids'):
        from .compat.memo_store import ReminderStore
        memos = ReminderStore({'serein_database':store.path}, initialize=False)
        for key in receipt['memo_ids']:
            if delivered is not None and 'memo:' + str(key) not in delivered:
                continue
            row = store.conn.execute('SELECT status FROM reminders WHERE id=?', (key,)).fetchone()
            if row and row[0] == 'active':
                marked = memos.mark_in_transaction(store.conn, key, receipt['round'], expected_version=receipt.get('memo_versions', {}).get(key))
                if marked is not None:
                    consumed.add('memo:' + str(key))
    if receipt.get('dream_morning_day') and features['dream_morning'] and (delivered is None or 'dream:' + str(receipt.get('dream_id')) in delivered):
        day = receipt['dream_morning_day']
        saved = store.conn.execute("SELECT value_json FROM background_state WHERE name='dream_morning_day'").fetchone()
        if not saved or json.loads(saved[0]) < day:
            from .compat.dreams import Dreams
            from .core.store import now
            key = receipt.get('dream_id')
            row = store.conn.execute("SELECT * FROM historical_works WHERE id=? AND kind='dream' AND id NOT IN (SELECT document_id FROM deletions)", (key,)).fetchone() if key else None
            if row:
                meta = json.loads(row['metadata_json'])
                if not meta.get('surfaced'):
                    meta.update(surfaced=True, surfaced_at=now())
                    Dreams.save_record(store, meta, row['body_md'])
                    Dreams.log_event(store,'surfaced',{'dream_id':key,'generated_at':meta.get('generated_at'),'surfaced_at':meta['surfaced_at'],'reason':'morning'})
            store.conn.execute('INSERT INTO background_state VALUES (?,?) ON CONFLICT(name) DO UPDATE SET value_json=excluded.value_json', ('dream_morning_day',encode(day)))
            if key:
                consumed.add('dream:' + str(key))
    row=store.conn.execute('SELECT value_json FROM background_state WHERE name=?',('anti_retreat:'+window_id,)).fetchone()
    if row:
        saved=json.loads(row[0]);pending=saved.get('pending',{})
        if receipt.get('anti_retreat_id'):
            if (delivered is None or 'anti_retreat:' + str(receipt.get('anti_retreat_id')) in delivered) and pending.get('id')==receipt['anti_retreat_id']:
                saved.update(last_round=receipt['round'],last_at=time.time(),pending={})
                consumed.add('anti_retreat:' + str(receipt.get('anti_retreat_id')))
        elif delivered is None and pending.get('round',0)<=receipt['round']:
            saved['pending']={}
        store.conn.execute('UPDATE background_state SET value_json=? WHERE name=?',(encode(saved),'anti_retreat:'+window_id))
    if features['persona']:
        row = store.conn.execute("SELECT value_json FROM background_state WHERE name='persona_gateway_round'").fetchone()
        baseline = json.loads(row[0]) if row else store.conn.execute(
            "SELECT COALESCE(MAX(CAST(value_json AS INTEGER)), 0) FROM background_state "
            "WHERE name GLOB 'feature_round:*' OR name GLOB 'memo_round:*'").fetchone()[0]
        receipt['persona_round'] = baseline + 1
        store.conn.execute('INSERT OR REPLACE INTO background_state VALUES (?,?)',
                           ('persona_gateway_round', encode(receipt['persona_round'])))
    store.conn.execute('INSERT INTO background_state VALUES (?,?) ON CONFLICT(name) DO UPDATE SET value_json=excluded.value_json',
        ('feature_round:'+window_id,encode(receipt.get('round',0))))
    return consumed


async def after_reply(database, window_id, query, message, messages, round_id=None, recalled_ids=None, *, persona_round=None, allowed=None):
    state = read_settings(database)
    if allowed is not None:
        for name in ("persona", "anti_retreat"):
            state["features"][name] = state["features"][name] and allowed[name]
    async def evaluate_persona():
        engine=persona_engine(database,'persona',state)
        if persona_round is None or persona_round % engine.evaluation_interval_rounds == 0:
            session = engine.shared_gateway_session()
            await engine.update_from_exchange(session,query,message,
                recalled_memory_ids=recalled_ids or [],recent_conversation_turns=conversation_turns(messages))
    tasks=[]
    if task_model(database,'persona'):
        if state['features']['persona']:tasks.append(evaluate_persona())
        if state['features']['anti_retreat']:
            tasks.append(evaluate_retreat(database,window_id,query,message,messages,round_id or current_round(database,window_id),state))
    for result in await asyncio.gather(*tasks,return_exceptions=True):
        if isinstance(result,Exception):
            logging.getLogger(__name__).warning('Post-reply evaluation failed: %s',type(result).__name__)


async def evaluate_retreat(database,window_id,query,message,messages,round_id,state):
    """One async detector per window; a signal is usable only on the following turn."""
    key='anti_retreat:'+window_id;token=uuid4().hex;stamp=time.time()
    with Store(database) as store,store.transaction(immediate=True):
        row=store.conn.execute('SELECT value_json FROM background_state WHERE name=?',(key,)).fetchone()
        saved=json.loads(row[0]) if row else {}
        if (saved.get('running_until',0)>stamp or saved.get('checked_round',-1)>=round_id
            or saved.get('pending',{}).get('round',0)>round_id
            or (saved.get('last_round') is not None and (round_id+1-saved['last_round']<6 or stamp-saved['last_at']<600))):return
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
            if saved.get('token')==token:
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
        row = store.conn.execute('SELECT session_id, conversation_id FROM raw_events WHERE id=?', (raw_id,)).fetchone()
        if not row or not row['session_id'].startswith('orangechat:'):
            return
        window = row['session_id']
        history = store.conn.execute('''SELECT role,text AS content FROM raw_events
            WHERE source='orangechat' AND session_id=? AND conversation_id=? AND id<=?
            ORDER BY id DESC LIMIT 18''', (window, row['conversation_id'], raw_id)).fetchall()
        if len(history) < 2 or history[1]['role'] != 'user':
            return
        turns = conversation_turns([dict(r) for r in reversed(history)])
        if not turns or turns[-1]['assistant_text'] != history[0]['content']:
            return
        key = 'orangechat_persona_round:' + window
        n = store.conn.execute('''INSERT INTO background_state(name,value_json) VALUES (?, '1')
            ON CONFLICT(name) DO UPDATE SET value_json=CAST(value_json AS INTEGER)+1
            RETURNING value_json''', (key,)).fetchone()[0]
    engine = persona_engine(database, 'persona', state)
    if int(n) % engine.evaluation_interval_rounds == 0:
        await engine.update_from_exchange(window, turns[-1]['user_text'], turns[-1]['assistant_text'],
                                          recent_conversation_turns=turns)
