from types import SimpleNamespace

from serein.recall import typed_surface


def candidate(kind, owner_id, score):
    return {
        'owner_kind':kind,'owner_id':owner_id,'title':owner_id,'memory_date':'2026-09-01',
        'score':score,'passages':[{'text':owner_id,'score':score}],
        'score_components':{'whole':score},'candidate_sources':[f'{kind}_whole_embedding'],
        'signal_scores':{'whole_cosine':score},
    }


def found(*, cues=(), keywords=(), intent='none'):
    return {
        'entity_scope':{'intent':intent},
        'lanes':{
            'scene':{'cue_search':{'matches':list(cues)}},
            'event':{'lexical_search':{'matches':list(keywords)}},
        },
    }


def test_weak_vector_tail_does_not_fill_direct_pool():
    ranked=[candidate('scene',f's{i}',.9-i*.02) for i in range(6)]
    ranked += [candidate('scene',f'weak{i}',.49-i*.01) for i in range(8)]
    rows,counts=typed_surface.select_candidate_pool(None,found(),ranked,[],SimpleNamespace(text='手机维修'))
    assert [row['owner_id'] for row in rows]==[f's{i}' for i in range(6)]
    assert counts['base_pool']==6 and counts['tail_rejected']==8


def test_cue_keyword_and_full_entity_expand_only_reranker_entry():
    ranked=[candidate('scene',f's{i}',.9-i*.02) for i in range(6)]
    ranked += [candidate('scene','cue',.42),candidate('event','keyword',.41),candidate('scene','entity',.40)]
    channels=found(
        cues=[{'owner_id':'cue','score':.71,'matched_cues':['一起修屏幕']}],
        keywords=[{'owner_id':'keyword','score':2.4,'specific_terms':['维修店']}],
        intent='recall_reference')
    matches=[{'owner_kind':'scene','owner_id':'entity','entity':'皮卡堂'}]
    rows,counts=typed_surface.select_candidate_pool(
        None,channels,ranked,matches,SimpleNamespace(text='还记得皮卡堂吗'))
    by_id={row['owner_id']:row for row in rows}
    assert set(by_id).issuperset({'cue','keyword','entity'})
    assert by_id['cue']['score']==.42 and by_id['cue']['signal_scores']['cue_cosine']==.71
    assert by_id['keyword']['score']==.41 and by_id['keyword']['specific_terms']==['维修店']
    assert by_id['entity']['score']==.40 and by_id['entity']['entity_handles']==matches
    assert counts['cue_expansion']==counts['keyword_expansion']==counts['entity_expansion']==1


def test_weak_cue_top_k_is_not_an_entry_signal():
    ranked=[candidate('scene',f's{i}',.9-i*.02) for i in range(6)]
    ranked.append(candidate('scene','weak-cue',.40))
    channels=found(cues=[{'owner_id':'weak-cue','score':.5499,'matched_cues':['语义接近但不足']}])
    rows,counts=typed_surface.select_candidate_pool(None,channels,ranked,[],SimpleNamespace(text='手机维修'))
    assert 'weak-cue' not in {row['owner_id'] for row in rows}
    assert counts['cue_expansion']==0


def test_saved_candidate_thresholds_change_only_tail_eligibility():
    ranked=[candidate('scene',f's{i}',.40-i*.01) for i in range(6)]
    ranked += [candidate('event','body-tail',.48),candidate('scene','cue-tail',.30)]
    channels=found(cues=[{'owner_id':'cue-tail','score':.56,'matched_cues':['语义改写线索']}])
    strict,_=typed_surface.select_candidate_pool(None,channels,ranked,[],SimpleNamespace(text='手机维修'),
        body_threshold=.50,cue_threshold=.57)
    relaxed,_=typed_surface.select_candidate_pool(None,channels,ranked,[],SimpleNamespace(text='手机维修'),
        body_threshold=.47,cue_threshold=.55)
    assert {row['owner_id'] for row in strict}=={f's{i}' for i in range(6)}
    assert {row['owner_id'] for row in relaxed}.issuperset({'body-tail','cue-tail'})
    assert all(row['entry_reasons']==['base_vector_rank'] for row in strict)


def test_entity_name_requires_recall_intent():
    ranked=[candidate('scene',f's{i}',.9-i*.02) for i in range(6)]
    ranked.append(candidate('scene','entity',.40))
    matches=[{'owner_kind':'scene','owner_id':'entity','entity':'皮卡堂'}]
    rows,_=typed_surface.select_candidate_pool(None,found(),ranked,matches,SimpleNamespace(text='皮卡堂'))
    assert 'entity' not in {row['owner_id'] for row in rows}


def test_vector_cache_is_keyed_by_exact_content():
    typed_surface._VECTOR_CACHE.clear()
    first=typed_surface._decode_vector('[1.0,0.0]')
    repeated=typed_surface._decode_vector('[1.0,0.0]')
    changed=typed_surface._decode_vector('[0.0,1.0]')
    assert repeated is first
    assert changed is not first and list(changed)==[0.0,1.0]


def test_rare_short_words_admit_deep_eligible_owners_with_a_fixed_pool():
    rows=[candidate('scene',str(i),.92-i*.002) for i in range(100)]
    catalog={r['owner_id']:{'title':'旧事','body':'一起散步'} for r in rows}
    for key in ['68','78','88','98','99']:
        catalog[key]['body']='我们聊过门票'
    catalog['99']['body']='门票原价二十元，现在七折。'
    catalog['forbidden']={'title':'门票','body':'门票三折'}
    snap=SimpleNamespace(catalog=catalog)
    query=SimpleNamespace(text='门票打几折？')
    picked,counts=typed_surface.select_candidate_pool(snap,found(),rows,[],query)
    assert len(picked)==20 and [r['owner_id'] for r in picked[:6]]==list('012345')
    ids=[r['owner_id'] for r in picked]
    assert len(set(ids))==20 and '99' in ids and 'forbidden' not in ids
    assert counts['document_keywords']==3 and counts['anchor_displaced']==3
    assert next(r for r in picked if r['owner_id']=='99')['score']==rows[-1]['score']
    assert len(typed_surface.select_candidate_pool(snap,found(),rows,[],query,limit=6)[0])==6
    assert not typed_surface._anchor_candidates(snap,rows,'一起散步')


def test_hook_skips_only_exact_envelopes_and_short_reactions():
    from serein.api.gateway import _skip_envelope
    mail='📭 信箱里多了新的信，有消息在等待你。\n\nSender <news@example.org> —— 《Newsletter》'
    card='[用户发起红包] ¥5.00（测试） · 待领取 · 附言 [互动单号:demo]'
    for text in [mail,card]:
        assert _skip_envelope(text)=='host_envelope'
        assert not _skip_envelope('还记得吗？'+text) and not _skip_envelope(text+'\n上次呢？')
    assert _skip_envelope('彩虹猫可还行')=='present_reaction'
    assert not _skip_envelope('之前那个可还行')
    assert not _skip_envelope('我上次发了多少红包？')


def test_topic_hints_are_live_adjacent_local_and_expiring(tmp_path):
    from serein.api.gateway import _recent_hints
    import json,sqlite3
    p=tmp_path/'history.db';db=sqlite3.connect(p)
    db.execute('CREATE TABLE raw_events (id INTEGER PRIMARY KEY, source, client, role, session_id, conversation_id, text, created_at, metadata_json)')
    for i,role,text in [(1,'user','那个蘑菇有多大？'),(2,'assistant','这颗蘑菇有手掌那么大。'),(3,'user','那这个呢')]:
        db.execute("INSERT INTO raw_events VALUES (?,'orangechat','orangechat',?,'current','c',?,'2026-01-01T00:00:00Z',?)",(i,role,text,json.dumps(dict(origin='live',assistant_id='demo',generation_completed=True))))
    db.commit()
    def read(s='current',at=1767225610):return _recent_hints(p,s,'那这个呢',at)
    assert '蘑菇' in read() and not read('other') and not read(at=1767226600)
    for assignment in ("conversation_id='other'", "metadata_json=json_set(metadata_json,'$.draft',1)","metadata_json=json_set(metadata_json,'$.memory_review_only',1)","metadata_json=json_set(metadata_json,'$.generation_completed',0)","text='蘑菇密码'"):
        db.execute('BEGIN');db.execute('update raw_events set '+assignment+' where id=2');db.commit()
        assert not read()
        db.execute("update raw_events set conversation_id='c',text='蘑菇',metadata_json=? where id=2",(json.dumps(dict(origin='live',assistant_id='demo',generation_completed=True)),));db.commit()
    db.close()


def test_literal_quantity_vs_analogy():
    check=typed_surface._literal_mismatch
    assert check('上次用了几分钟？', {'body':'就像五分钟那么短。'})
    assert not check('上次用了几分钟？', {'body':'五分钟差不多。'})
    assert not check('上次用了几分钟？', {'body':'就像五分钟那么短。实际花了三分钟。'})
    assert not check('你比喻成几分钟？', {'body':'就像五分钟那么短。'})
    assert check('10美元续费了订阅', {'body':'要是能订阅人类就好了。'})
    assert not check('10美元续费了订阅', {'body':'上回订阅花了9美元。'})


def test_hook_envelope_does_not_call_provider():
    from fastapi import FastAPI
    from fastapi.testclient import TestClient
    from serein.api.gateway import routes
    app=FastAPI();app.include_router(routes(SimpleNamespace(),[]))
    with TestClient(app) as client:
        value=client.post('/api/hook/recall',json={'query':'[用户发起转账] ¥12.00 [互动单号:demo]'}).json()
        assert not value['cards'] and not value['recalled_ids']
        assert value['debug']['semantic_recall_debug']['route_action']=='skip'
        assert not value['debug']['semantic_recall_debug']['called']


def test_author_reference_preserves_quotes_and_shared_perspective():
    from serein.recall.person_references import resolve_person_references
    who={'user_name':'Ada','ai_name':'Bo'}
    assert resolve_person_references('我写的那本小说叫什么',who)=='Ada写的那本小说叫什么'
    assert resolve_person_references('你写的故事',who)=='Bo写的故事'
    for text in ('“你写的故事”','我们写的故事','你喜欢的故事','我写的代码'):
        assert resolve_person_references(text,who)==text
