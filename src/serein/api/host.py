"""Host-owned delivery acknowledgements and archive-backed evidence selection."""
import json
from fastapi import APIRouter, BackgroundTasks, HTTPException, Query
from ..core.store import Store, encode, Conflict
from ..compat.raw_archive import raw_archive
from .host_observation import observation, project_observation
from ..hook_companion import acknowledge_in_transaction, utf16_units


def routes(settings, auth):
    router=APIRouter(dependencies=auth)
    with Store(settings.database) as store:
        store.conn.execute('CREATE TABLE IF NOT EXISTS host_deliveries '
            '(id INTEGER PRIMARY KEY, receipt_id TEXT UNIQUE NOT NULL, payload TEXT NOT NULL)')

    @router.post('/v1/host/deliveries')
    def delivered(body:dict, background_tasks: BackgroundTasks):
        if not body.get('receipt_id') or not body.get('window_id') or not isinstance(body.get('delivered_ids'),list):
            raise HTTPException(400,'receipt_id, window_id and actually delivered_ids are required')
        if len(body['delivered_ids'])>500 or any(not isinstance(k,str) for k in body['delivered_ids']):
            raise HTTPException(400,'Invalid delivery IDs')
        metadata=observation(body)
        companion_result = None
        companion_ack = body.get('companion_ack')
        request_status = metadata['request_status'] if metadata else 'completed'
        if request_status == 'incomplete':
            companion_ack = None  # Tool continuation still owns the prepared receipt.
        if companion_ack is not None:
            if not isinstance(companion_ack, dict) or type(companion_ack.get('success')) is not bool:
                raise HTTPException(400, 'Invalid companion acknowledgement')
            success = companion_ack['success'] and request_status == 'completed'
            ack_ids = companion_ack.get('delivered_ids', [])
            companion_id = companion_ack.get('receipt_id')
            if (not isinstance(companion_id, str) or not companion_id.startswith('companion:')
                    or not isinstance(ack_ids, list) or len(ack_ids) > 8
                    or any(not isinstance(item, str) for item in ack_ids)):
                raise HTTPException(400, 'Invalid companion IDs')
            query = companion_ack.get('query')
            query_hash = companion_ack.get('query_hash', '')
            reply = companion_ack.get('reply')
            history = companion_ack.get('history', [])
            if (not isinstance(query_hash, str)
                    or any(value is not None and (not isinstance(value, str) or utf16_units(value) > 20000)
                           for value in (query, reply))
                    or not isinstance(history, list) or len(history) > 16 or any(
                        not isinstance(item, dict) or set(item) != {'role', 'content'} or
                        item['role'] not in ('user', 'assistant') or not isinstance(item['content'], str) or
                        utf16_units(item['content']) > 4096 for item in history)):
                raise HTTPException(400, 'Invalid companion text or history')
        fields={k:body[k] for k in ('receipt_id','window_id','delivered_ids')}
        if metadata is not None:
            fields['observation']=metadata
        payload=encode(fields)
        # Reserve the writer before reading the existing receipt. A deferred
        # read-to-write upgrade fails immediately if a background writer is busy.
        with Store(settings.database) as store,store.transaction(immediate=True):
            old=store.conn.execute('SELECT * FROM host_deliveries WHERE receipt_id=?',(body['receipt_id'],)).fetchone()
            if old and old['payload']!=payload:
                previous=json.loads(old['payload'])
                # An older service may have accepted only the legacy fields. Enrich that exact
                # receipt once; never change its delivery IDs or replace existing diagnostics.
                if metadata is not None and 'observation' not in previous and previous == {k:body[k] for k in ('receipt_id','window_id','delivered_ids')}:
                    store.conn.execute('UPDATE host_deliveries SET payload=? WHERE receipt_id=?',(payload,body['receipt_id']))
                else:
                    raise Conflict('Delivery receipt already records a different acknowledgement')
            if companion_ack is not None:
                try:
                    companion_result = acknowledge_in_transaction(
                        store.conn, companion_id, body['window_id'], ack_ids, success=success,
                        query=query, query_hash=query_hash, reply=reply, history=history,
                        assistant_id=companion_ack.get('assistant_id'), database_path=str(settings.database))
                except Conflict as error:
                    raise HTTPException(409, str(error)) from None
                except ValueError as error:
                    raise HTTPException(400, str(error)) from None
            store.conn.execute('INSERT OR IGNORE INTO host_deliveries(receipt_id,payload) VALUES (?,?)',(body['receipt_id'],payload))
        if companion_result and companion_result.get('delayed_upload'):
            from ..chat_features import uploaded_persona
            background_tasks.add_task(uploaded_persona, settings.database, companion_result['delayed_upload'])
        if companion_result and companion_result.get('after_reply'):
            after = companion_result['after_reply']
            from ..chat_features import after_reply
            background_tasks.add_task(after_reply, settings.database, body['window_id'], after['query'],
                                      after['reply'], after['history'], round_id=after.get('round'),
                                      recalled_ids=after.get('recalled_ids', []),
                                      persona_round=after.get('persona_round'), allowed=after.get('allowed'), branch=after.get('branch'))
        return {'status':'recorded','reported_by':'host','delivered_ids':body['delivered_ids'],
                'receipt_id':body['receipt_id'], **({'observation_version':1} if metadata is not None else {}),
                **({'companion_status': companion_result.get('status')} if companion_result else {})}

    @router.get('/v1/host/deliveries')
    def history(limit:int=Query(80,ge=1,le=200),before_id:int=0,
                after_id:int | None=Query(None,ge=0),review_ids:str=''):
        if after_id is not None and before_id:
            raise HTTPException(400, 'Use either before_id or after_id')
        ids=list(dict.fromkeys(int(value) for value in review_ids.split(',') if value.isdigit() and int(value)>0))[:500]
        with Store(settings.database,read_only=True) as store:
            if after_id is not None:
                rows=store.conn.execute('SELECT * FROM host_deliveries WHERE id>? ORDER BY id ASC LIMIT ?',
                    (after_id,limit+1)).fetchall()
            else:
                rows=store.conn.execute('SELECT * FROM host_deliveries WHERE (?=0 OR id<?) ORDER BY id DESC LIMIT ?',
                    (before_id,before_id,limit+1)).fetchall()
            reviewed=store.conn.execute('SELECT * FROM host_deliveries WHERE id IN ('+','.join('?' for _ in ids)+') ORDER BY id DESC',ids).fetchall() if ids else []
        def serialize(row):
            payload=json.loads(row['payload'])
            return {'id':row['id'],**payload,'reported_by':payload.get('reported_by','host'),
                'gateway_memory_injected_ids':payload['delivered_ids'],
                'hook_memory_outcome':'injected' if payload['delivered_ids'] else 'no_match',
                'gateway_memory_trigger':'host_acknowledgement','session_id':payload['window_id'],
                **project_observation(payload)}
        items=[serialize(row) for row in rows[:limit]]
        next_id=items[-1]['id'] if items else 0
        return {'status':'ok','items':items,'has_more':len(rows)>limit,'next_before_id':next_id,
            **({'reviewed_items':[serialize(row) for row in reviewed if row['id'] not in {item['id'] for item in items}]} if ids else {}),
            **({'next_after_id':next_id or after_id} if after_id is not None else {})}

    @router.post('/v1/host/messages/search')
    def search(body:dict):
        archive=raw_archive(settings)
        ids=body.get('messageIds') or body.get('message_ids')
        limit=max(1,min(100,int(body.get('limit') or 30)))
        before=int(body.get('beforeId') or 0)
        context=int(body.get('contextMessageId') or 0)
        query=str(body.get('query') or '').strip()
        more=False
        mode='search' if query else 'browse'
        if ids:
            if not isinstance(ids,list) or not 1<=len(ids)<=100:
                raise HTTPException(400,'Select at most 100 messages')
            with Store(settings.database,read_only=True) as store:
                rows=store.conn.execute('SELECT * FROM raw_events WHERE id IN ('+','.join('?' for _ in ids)+') ORDER BY id',ids).fetchall()
                items=[archive._row_to_event(r) for r in rows]
        else:
            with Store(settings.database,read_only=True) as store:
                if context:
                    target=store.conn.execute('SELECT * FROM raw_events WHERE id=?',(context,)).fetchone()
                    if target is None:
                        raise HTTPException(404,'Original context message not found')
                    radius=max(1,min(20,int(body.get('contextRadius') or 6)))
                    scope=(target['source'],target['session_id'])
                    earlier=store.conn.execute('SELECT * FROM raw_events WHERE source=? AND session_id=? AND id<? ORDER BY id DESC LIMIT ?',(*scope,context,radius)).fetchall()
                    later=store.conn.execute('SELECT * FROM raw_events WHERE source=? AND session_id=? AND id>=? ORDER BY id LIMIT ?',(*scope,context,radius+1)).fetchall()
                    rows=list(reversed(earlier))+later
                    mode='context'
                else:
                    session=str(body.get('sessionId') or body.get('session_id') or '')
                    conditions=['(?=0 OR id<?)','(?=\'\' OR session_id=?)']
                    params=[before,before,session,session]
                    if query.startswith('#'):
                        conditions.append('(source_event_id=? OR CAST(id AS TEXT)=?)');params.extend([query[1:]]*2)
                    elif query:
                        conditions.append('instr(text,?)>0');params.append(query)
                    rows=store.conn.execute('SELECT * FROM raw_events WHERE '+' AND '.join(conditions)+' ORDER BY id DESC LIMIT ?',(*params,limit+1)).fetchall()
                    more=len(rows)>limit;rows=rows[:limit]
                items=[archive._row_to_event(r) for r in rows]
        messages=[{**r,'content':r['text'],'source_system':r['source'],
                   'source_message_id':r['source_event_id'] or str(r['id'])} for r in items]
        return {'status':'ok','messages':messages,'items':messages,'count':len(messages),'mode':mode,
                'target_message_id':context or None,'has_more':more,
                'next_before_id':min((r['id'] for r in messages),default=0)}
    return router
