"""Synthetic rerolls through gateway, Hook (with and without upload), and late evaluation."""
import asyncio
import json
from unittest.mock import patch

import httpx
import pytest

from serein import reply_selection as selection
from serein.chat_features import current_round
from serein.compat.persona_engine import PersonaStateEngine as Engine
from serein.core.store import Store
from serein.deployment import save_settings
from test_public_settings import deployment
from test_companion_wiring import configure, evaluation
from test_hook_companion_v2 import _prepare, _ack


def model(monkeypatch, replies=()):
    sent = []
    replies = iter(replies)
    def handle(request):
        body = json.loads(request.content)
        if body['model'] == 'persona-model':
            data = evaluation()
            reply = json.loads(body['messages'][1]['content'])['assistant_response']
            data['relationship_delta']['trust'] = -.02 if reply=='old' else .02
            text = json.dumps(data)
        else:
            sent.append(json.dumps(body['messages']))
            text = next(replies)
            if not text:
                return httpx.Response(400,json={'error':{'message':'synthetic failure'}})
        return httpx.Response(200,json={'choices':[{'message':{'role':'assistant','content':text},
                                                   'finish_reason':'stop'}]})
    original = httpx.AsyncClient
    monkeypatch.setattr(httpx,'AsyncClient',lambda **kw: original(transport=httpx.MockTransport(handle),**kw))
    async def detect(self,query,history):
        return {'triggered':history[-1]['assistant_text']=='old','nudge':'OLD_ALERT'}
    monkeypatch.setattr(Engine,'detect_conflict_nudge',detect)
    return sent


def setup(deployment, monkeypatch, replies=(), via_upload=False):
    settings,client = deployment
    configure(client,False)
    save_settings(settings.database,{'features':{'anti_retreat':True}})
    name = 'orangechat_persona_round:orangechat:a:w' if via_upload else 'persona_gateway_round'
    with Store(settings.database) as db:
        db.conn.execute("INSERT INTO background_state VALUES (?, '2')",(name,))
    return settings.database,client,model(monkeypatch,replies)


def snapshot(database):
    with Store(database,read_only=True) as db:
        def rows(sql):
            return [r[0] for r in db.conn.execute(sql)]
        return (rows('SELECT assistant_excerpt FROM persona_events ORDER BY id'),
                rows('SELECT text FROM raw_events WHERE id NOT IN (SELECT raw_id FROM superseded_replies) ORDER BY id'),
                rows('SELECT trust FROM persona_global_state')[0])


def test_gateway_retry_failure_reroll_and_previous_switch(deployment,monkeypatch):
    db,c,sent = setup(deployment,monkeypatch,['old',None,'new','new','next'])
    user = {'role':'user','content':'q'}
    def send(*history):
        return c.post('/v1/chat/completions',headers={'X-Serein-Window-ID':'w'},json={'messages':[user,*history]})
    send().raise_for_status()
    assert snapshot(db)==(['old'],['q','old'],pytest.approx(.48))
    assert not send().is_success
    assert snapshot(db)==(['old'],['q','old'],pytest.approx(.48))
    for _ in range(2):
        send().raise_for_status()
        assert snapshot(db)==(['new'],['q','new'],pytest.approx(.52))
        assert current_round(db,'w')==1
    assert all('OLD_ALERT' not in s for s in sent)
    send({'role':'assistant','content':'old'}, {'role':'user','content':'continue'}).raise_for_status()
    assert 'OLD_ALERT' in sent[-1]
    assert snapshot(db)==(['old'],['q','old','continue','next'],pytest.approx(.48))
    with Store(db,read_only=True) as store:
        assert store.conn.execute('SELECT COUNT(*) FROM raw_events').fetchone()[0]==5


@pytest.mark.parametrize('order',['hook_only','first_upload','first_ack','mixed','late_old'])
def test_hook_reroll_keeps_one_effect_and_selected_upload(deployment,monkeypatch,order):
    via = order!='hook_only'
    db,c,_ = setup(deployment,monkeypatch,via_upload=via)
    window = 'orangechat:a:w'
    def prepare(turn='u',previous=None):
        return _prepare(c,'q',window,turn_id=turn,companion_evaluation=True,
                        persona_via_upload=via,previous_assistant_id=previous)
    def upload(message):
        role = 'user' if message=='u' else 'assistant'
        event = dict(source_event_id=window+':'+message,role=role,text='q' if role=='user' else message,
                     metadata={'turn_id':'u','message_id':message,'assistant_id':'a','origin':'live'})
        c.post('/api/ingest-raw',json=dict(source='orangechat',client='orangechat',session_id=window,
                                          conversation_id='w',events=[event])).raise_for_status()
    if via:
        upload('u')
    for text in ('old','new'):
        turn = prepare()
        assert turn['evaluation_required'] and 'OLD_ALERT' not in turn['companion_context']
        early = order=='first_upload' or (order=='mixed' and text=='new')
        if early:
            upload(text)
        ack = dict(host=text,turn_id='u',assistant_id=text,query='q',reply=text,history=[])
        assert _ack(c,turn,**ack).json()['companion_status']=='acknowledged'
        assert _ack(c,turn,**ack).json()['companion_status']=='duplicate'
        if via and not early and not (order=='late_old' and text=='old'):
            upload(text)
    if via:
        upload('old')
    assert snapshot(db)==(['new'],['q','new'] if via else [],pytest.approx(.52))
    assert current_round(db,window)==1
    if order!='late_old':
        next_turn = prepare('u2','old')
        assert 'OLD_ALERT' in next_turn['companion_context']
        assert snapshot(db)==(['old'],['q','old'] if via else [],pytest.approx(.48))
        prepare('u2','new')
        assert snapshot(db)==(['new'],['q','new'] if via else [],pytest.approx(.52))


def test_new_ack_precedes_older_ack(deployment,monkeypatch):
    db,c,_ = setup(deployment,monkeypatch)
    a,b = [_prepare(c,'q','w',turn_id='u',companion_evaluation=True) for _ in range(2)]
    for turn,text in [(b,'new'),(a,'old')]:
        _ack(c,turn,host=text,assistant_id=text,query='q',reply=text,history=[]).raise_for_status()
    assert snapshot(db)==(['new'],[],pytest.approx(.52))
    assert current_round(db,'w')==1


def test_late_persona_and_interleaved_window(deployment):
    settings,_ = deployment
    db = settings.database
    engine = Engine({'serein_database':db})
    def choose(*branch):
        with Store(db) as store,store.transaction(immediate=True):
            selection.choose(store.conn,*branch)
    async def update(window,reply,delta,late=False):
        key = (window,'u',reply)
        choose(*key)
        async def evaluate(*args):
            if late:
                choose(window,'u','replacement')
            data = evaluation()
            data['relationship_delta']['trust']=delta
            data['inner_thought']=reply
            return data,'',None
        with patch.object(engine,'_evaluate_exchange',evaluate):
            await engine.update_from_exchange('shared','q',reply,branch=key)
    asyncio.run(update('a','old',-.02))
    asyncio.run(update('b','other',.03))
    asyncio.run(update('c','late',-.01,late=True))
    assert snapshot(db)==(['old','other'],[],pytest.approx(.51))
    asyncio.run(update('a','new',.02))
    assert snapshot(db)==(['other','new'],[],pytest.approx(.55))
    choose('a','u','old')
    assert snapshot(db)==(['old','other'],[],pytest.approx(.51))
    with Store(db,read_only=True) as store:
        assert store.conn.execute('SELECT inner_thought FROM persona_session_state').fetchone()[0]=='other'


def test_identical_text_in_another_window_is_an_independent_choice(deployment):
    settings,_ = deployment
    db = settings.database
    engine = Engine({'serein_database':db})
    def choose(window,answer):
        with Store(db) as store,store.transaction(immediate=True):
            selection.choose(store.conn,window,'u',answer)
    with patch.object(engine,'_evaluate_exchange',return_value=(evaluation(),'',None)):
        for window in ('w','other'):
            choose(window,'yes')
            asyncio.run(engine.update_from_exchange('shared','q','yes',branch=(window,'u','yes')))
            if window=='w':
                choose(window,'second')
        choose('w','yes')
        assert snapshot(db)==(['yes','yes'],[],pytest.approx(.54))
        choose('w','second')
        assert snapshot(db)==(['yes'],[],pytest.approx(.52))


def test_upload_without_companion_follows_creation_and_explicit_choice(deployment):
    settings,c = deployment
    window = 'orangechat:a:w'
    def upload(name,second,previous=None):
        role = 'user' if previous else 'assistant'
        event = dict(source_event_id=window+':'+name,role=role,text=name,
                     created_at=f'2026-01-10T00:00:{second:02d}Z',
                     metadata={'turn_id':name if previous else 'u','message_id':name,
                               'previous_assistant_id':previous,'origin':'live'})
        c.post('/api/ingest-raw',json=dict(source='orangechat',session_id=window,
                                           conversation_id='w',events=[event])).raise_for_status()
        with Store(settings.database,read_only=True) as store:
            return selection.current(store.conn,window,'u')['reply_id']
    assert upload('second',2)=='second'
    assert upload('first',1)=='second'
    assert upload('next',3,'first')=='first'
    assert upload('third',4)=='third'
