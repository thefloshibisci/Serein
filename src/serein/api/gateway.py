"""Existing Bridge Hook transport; the host remains delivery authority."""

import time
import math
import json
import re
import sqlite3
from contextlib import closing
from pathlib import Path

from fastapi import APIRouter, HTTPException
from ..recall.germany.gateway import GatewayService


# Only generated envelopes, not user discussion of payments or e-mail.
_PAYMENT = re.compile(r'\[用户发起(?:红包|转账)\]\s*[¥￥]\s*\d+(?:\.\d{1,2})?[^\n]*\[互动单号[:：][^\]\n]+\]')
_MAIL = re.compile(r'📭\s*信箱里多了新的信，有消息在等待你。\s*[^\n]+?\s*——\s*《[^\n]+》\s*')
_REACTION = re.compile(r'[\u4e00-\u9fffA-Za-z]{1,10}(?:可还行|可还好|真有你的|也是绝了)[啊呀哦啦呢]*[！!。～~]*')
_FOLLOWUP = re.compile(r'(?:那|所以|还有|然后|对了)?(?:这个|那个|那次|这次|它|我|你|那后来|后来)(?:呢|怎么样了?|是哪一个|是什么|怎么说|叫什么|怎么办|还记得吗|有多大|是什么颜色的?|是什么样的?)[吗呀啊呢嘛？?！!。～~]*')


def _skip_envelope(text):
    if len(text)>2000:return ''
    if _PAYMENT.fullmatch(text) or _MAIL.fullmatch(text):
        return 'host_envelope'
    if _REACTION.fullmatch(text) and not re.search('记得|想起|上次|以前|之前|那次|我们的|咱们的',text):
        return 'present_reaction'
    return ''


def _recent_hints(database, session, text, now):
    """Single live window, adjacent turn, no raw prompt concatenation or caching."""
    if not database or not isinstance(session,str) or not session or len(session)>250 or not _FOLLOWUP.fullmatch(text):
        return ()
    from ..compat.originals import READABLE
    from ..pipeline_source_guard import selected_replies
    from ..recall.germany.memory_recall.fact_event_lexical_shadow import lexical_terms
    try:
        with closing(sqlite3.connect(Path(database).resolve().as_uri()+'?mode=ro',uri=True,timeout=.04)) as db:
            rows=db.execute(f'''SELECT role,substr(text,1,512),conversation_id,metadata_json,
                   (julianday(created_at)-2440587.5)*86400,({READABLE}),client
                FROM raw_events r WHERE source='orangechat' AND session_id=?
                {selected_replies(db)} ORDER BY id DESC LIMIT 3''',(session,)).fetchall()
        if not rows:return ()
        if rows[0][0]=='user' and rows[0][1].strip()==text:
            current=rows.pop(0)
        else:current=None
        if len(rows)<2 or [r[0] for r in rows[:2]]!=['assistant','user']:return ()
        pair=rows[:2]; chain=([current] if current else [])+pair
        if not pair[0][2] or any(not ok or conv!=pair[0][2] or client!='orangechat' or not ts or
                not 0<=now-ts<=600 for _,_,conv,_,ts,ok,client in chain):return ()
        if any(a[4]<b[4] for a,b in zip(chain,chain[1:])):return ()
        meta=[json.loads(r[3]) for r in chain]
        if not meta[0].get('assistant_id') or any(m.get('assistant_id')!=meta[0]['assistant_id'] or
                m.get('origin')!='live' or any(m.get(key) for key in ('memory_event_source','memory_review_only','internal')) for m in meta):return ()
        if json.loads(pair[0][3]).get('generation_completed') is not True or _skip_envelope(pair[1][1].strip()):return ()
        if any(re.search(r'密码|口令|密钥|验证码|https?://|@|\d{5}',r[1]) for r in pair):return ()
        # Only shared terms can propose candidates. Reranking also requires an
        # independent match in eligible documents; never forward the raw turn.
        return tuple(dict.fromkeys(term for term in lexical_terms(pair[1][1][:160])
                     if re.fullmatch('[\u4e00-\u9fff]{2,8}',term) and term in pair[0][1]))[:4]
    except (sqlite3.Error,ValueError,TypeError,AttributeError,OSError):
        return ()


def routes(services,auth):
    router=APIRouter(dependencies=auth)
    database=getattr(getattr(services,'_settings',None),'database',None)
    @router.get('/api/gateway-injections')
    def history(session_id:str='',limit:int=20,before_id:int=0,review_ids:str='',include_context:bool=False,
                after_id:int | None=None):
        from ..compat.gateway_history import GatewayHistory
        if after_id is not None and (after_id < 0 or before_id):
            raise HTTPException(400, 'Use either before_id or nonnegative after_id')
        store=GatewayHistory(services._settings.database)
        limit=max(1,min(100,limit))
        rows=store.list_injection_debug(session_id=session_id,limit=limit+1,before_id=before_id,
            after_id=after_id,include_context=include_context,visible_only=True)
        items=rows[:limit]
        ids=list(dict.fromkeys(int(value) for value in review_ids.split(',') if value.isdigit() and int(value)>0))[:500]
        reviewed=store.list_injection_debug(session_id=session_id,ids=ids,limit=len(ids),include_context=include_context,visible_only=True) if ids else []
        next_id=items[-1]['id'] if items else None
        return {'status':'ok','items':items,'reviewed_items':[row for row in reviewed if row['id'] not in {item['id'] for item in items}],
            'has_more':len(rows)>limit,'next_before_id':next_id,'next_cursor':str(next_id) if next_id else None,
            **({'next_after_id':next_id if next_id is not None else after_id} if after_id is not None else {})}

    @router.post('/api/hook/recall')
    def recall(body: dict):
        query=str(body.get('query') or body.get('message') or body.get('prompt') or '').strip()
        if not query:raise HTTPException(400,'query is required')
        simulation=str(body.get('simulation') or '').lower() in ('true','1','yes')
        threshold=body.get('direct_threshold')
        if 'direct_threshold' in body:
            if not simulation:
                raise HTTPException(400, 'threshold_override_requires_simulation')
            if type(threshold) not in (int,float) or not math.isfinite(threshold) or not 0 <= threshold <= 1:
                raise HTTPException(400, 'direct_threshold must be a number between 0 and 1')
        ablation=str(body.get('recall_ablation') or 'normal')
        if ablation not in ('normal','without_cues','without_embedding'):
            raise HTTPException(400,'Unsupported recall ablation')
        if ablation!='normal' and not (simulation and body.get('simulation_scope','full_shadow')=='full_shadow'
            and body.get('recall_mode') in ('full','gateway','parity')):
            raise HTTPException(400,'recall_ablation_requires_simulation_debug_full')
        maximum=max(0,min(5,int(body.get('max_notes',body.get('max_cards',2)))))
        char_limit=max(160,min(2400,int(body.get('max_chars',1200))))
        from ..recall.typed_surface import _hook_clock, mark
        import logging
        turn_id = body.get('turn_id') if isinstance(body.get('turn_id'), str) else ''
        if database and not simulation and body.get('session_id') and body.get('previous_assistant_id'):
            from ..reply_selection import previous
            previous(database,body['session_id'],body['previous_assistant_id'])
        start=time.monotonic()
        deadline=None if simulation else start+4.4
        trace={'last':start,'ms':{}}
        token=_hook_clock.set(None if simulation else trace)
        result={}
        skip=_skip_envelope(query) if maximum else ''
        try:
            hints=_recent_hints(getattr(getattr(services,'_settings',None),'database',None),
                body.get('session_id'),query,time.time()) if maximum and not simulation and not skip else ()
            result=services.recall(query,method='semantic',mode='surface',min_cosine=.5,limit=max(1,maximum),
                user_utterance=True, **({'topic_hints':hints} if hints else {}),
                delivered_ids=body.get('delivered_ids',[]),exclude_ids=body.get('exclude_ids',[]),
                use_passages=body.get('use_passages'),body_char_limit=char_limit,
                delivered_menu_keys=body.get('delivered_menu_keys',[]),recall_ablation=ablation,
                deadline_at=deadline, **({'threshold_override':threshold} if threshold is not None else {})) if maximum and not skip else {'cards':[],'context':'','selected_refs':[]}
        except Exception as error:
            if body.get('companion') is not True or simulation:
                raise
            result={'status':'unavailable','reason':'recall_unavailable','cards':[],
                    'context':'','selected_refs':[],
                    'routing':{'action':'skip','route':'recall_unavailable','reason':'recall_unavailable'}}
            logging.getLogger('uvicorn.error.serein_recall').warning(
                'hook_recall_unavailable; companion context will continue (%s)', type(error).__name__)
        finally:
            mark('finish')
            _hook_clock.reset(token)
            if not simulation:
                logging.getLogger('uvicorn.error.serein_recall').info(
                    'hook_ms=%d stages=%s cards=%d budget_skip=%s rerank_error=%s failed=%s vector_mode=%s owners_read=%d rerank_reason=%s',
                    round((time.monotonic()-start)*1000),trace['ms'],len(result.get('cards',[])),
                    str(result.get('reason','')).startswith('hook_deadline'),bool(result.get('reranker_error')),not result,
                    trace.get('vector_mode','none'),trace.get('owners_read',0),
                    result.get('reranker_error') or 'none')
        if skip:
            result.update(status='skipped', reason=skip, routing={'action':'skip','route':skip,'reason':skip})
        if not maximum or skip=='present_reaction':
            from ..core.preferences import Preferences, surface
            if not skip or getattr(services, '_settings', None):
                result = surface(result, Preferences(services._settings.database).match(query))
        cards=result['cards']
        context=GatewayService._clip_text(result['context'],max(160,min(12000,int(body.get('max_context_chars',4200)))))
        route=result.get('routing',{})
        semantic={'called':not bool(skip),'route':route.get('route',''),'route_action':route.get('action','recall'),
            'recall_ablation':{'mode':ablation,'authored_cues_enabled':ablation!='without_cues',
                'body_embedding_enabled':ablation!='without_embedding','route_embedding_enabled':True},
            'score':route.get('score'),'margin':route.get('margin'),
            'semantic_recall_router':{'route':route.get('route',''),'action':route.get('action','recall'),
            'score':route.get('score'),'margin':route.get('margin'),'reason':route.get('reason',''),
            'routes':route.get('scores',[])},'pre_candidate_gate':result.get('pre_candidate_gate'),
            'surface_reranker_gate':result.get('surface_reranker_gate')}
        typed={key:value for key,value in result.items() if key not in ('context','full_additional_context','additional_context','pools','cards')}
        response = {'ok':True,'query':query,'session_id':str(body.get('session_id') or 'hook'),
            'cards':cards,'notes':cards,'recalled_ids':result['selected_refs'],
            'preferences':result.get('preferences',[]),
            'memory_context':GatewayService._render_hook_recall_full_additional_context(context),
            'additional_context':GatewayService._render_hook_recall_full_additional_context(context),
            'debug':{'mode':'full_gateway','semantic_recall_debug':semantic,'typed_event_scene_live':typed,
                     'recalled_bucket_ids':result['selected_refs'],'records_injections':False},'injected':False}

        if body.get('companion') is True and not simulation:
            if not isinstance(body.get('session_id'), str) or not body['session_id'].strip():
                raise HTTPException(400, 'Stable session_id required')
            prepare_features(database, response, persona_via_upload=body.get('persona_via_upload') is True,
                             companion_evaluation=body.get('companion_evaluation') is True, turn_id=turn_id)
        return response

    return router


def prepare_features(database, response, *, persona_via_upload=False, companion_evaluation=False, turn_id=''):
    from ..chat_features import prepare_context, next_persona_round, evaluation_enabled, persona_due
    from ..core.store import Store, digest
    from ..deployment import read_settings
    from ..hook_companion import (new_receipt_id, save_receipt, utf16_units, ensure_companion_tables,
                                  release_claims_in_transaction)
    from .chat import current_time_context
    state = read_settings(database)
    flags = state['features']
    ambient = current_time_context(state['clock']['timezone']) if flags['current_time'] else ''
    ambient = ambient.encode('utf-16-le')[:8000].decode('utf-16-le', errors='ignore')
    memory = response['memory_context']
    if utf16_units(memory) + utf16_units(ambient) > 12000:
        # Never attach delivery IDs to a partial memory block.
        memory = response['memory_context'] = ''
        response['recalled_ids'] = []
    remaining = 12000 - utf16_units(memory) - utf16_units(ambient)

    enabled = {k: flags[k] for k in ('memos', 'dream_morning', 'persona', 'anti_retreat')}
    can_evaluate = companion_evaluation and evaluation_enabled(state)
    enabled['persona'] = enabled['persona'] and can_evaluate and not persona_via_upload
    window = response['session_id']
    receipt_id, text, ids = '', '', []
    if any(enabled.values()):
        receipt_id = new_receipt_id()
        try:
            text, receipt = prepare_context(database, window, response['query'], {**state, 'features':enabled},
                                            companion_receipt_id=receipt_id, budget=remaining, turn_id=turn_id)
            need_persona = False
            if enabled['persona']:
                with Store(database, read_only=True) as store:
                    need_persona = persona_due(store.conn, receipt.get('persona_round') or next_persona_round(store.conn))
            evaluation = {'persona':need_persona, 'anti_retreat':can_evaluate and receipt.pop('retreat_due', False)}
            receipt.update(features=enabled, persona_via_upload=persona_via_upload, evaluation=evaluation, evaluation_required=any(evaluation.values()),
                           selected=response['recalled_ids'] if memory else [], query_hash=digest(response['query']))
            ttl = receipt.pop('companion_ttl_seconds', 900)
            prefix = receipt.pop('anti_retreat_start_utf16', None)
            save_receipt(database, receipt_id, window, receipt)
            response['companion_ttl_seconds'] = ttl
            if prefix is not None:
                response['anti_retreat_start_utf16'] = prefix
            ids = receipt['companion_ids']
            if receipt['evaluation_required']:
                response['evaluation_required'] = True
        except Exception as error:
            import logging
            logging.getLogger(__name__).warning('Hook context unavailable: %s', type(error).__name__)
            try:
                with Store(database) as store, store.transaction(immediate=True):
                    ensure_companion_tables(store.conn)
                    release_claims_in_transaction(store.conn, receipt_id)
            except sqlite3.Error:
                logging.getLogger(__name__).warning('Hook claims will expire automatically')
            receipt_id, text = '', ''
    response.update(additional_context='\n\n'.join(part for part in (memory, ambient, text) if part),
                    companion_context=text, ambient_context=ambient, companion_ids=ids,
                    companion_receipt_id=receipt_id)
