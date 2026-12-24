import hashlib
import json
import pytest
from unittest.mock import AsyncMock, Mock, patch

from serein.compat.memo_store import ReminderStore
from serein.core.store import Store
from serein.hook_companion import new_receipt_id, save_receipt
from test_public_settings import deployment


def test_companion_delivery_uses_host_receipt_and_is_idempotent(deployment):
    settings, client = deployment
    client.patch('/v1/settings', json={'features': {'memos': True}}).raise_for_status()
    memos = ReminderStore({'serein_database': settings.database})
    memos.create(title='Synthetic memo', content='Only once', channel='session', session_id='window-a',
                 reminder_id='memo-a', repeat_rule='once')
    with patch('serein.application.Services.recall', return_value={'cards': [], 'selected_refs': [], 'context': ''}):
        prepared = client.post('/api/hook/recall', json={
            'query': 'Synthetic question', 'session_id': 'window-a', 'max_notes': 0, 'companion': True,
        }).json()
    assert prepared['recalled_ids'] == []
    assert 'Only once' in prepared['companion_context']
    assert prepared['companion_ids'] == ['memo:memo-a']
    body = {
        'receipt_id': 'host:companion-a', 'window_id': 'window-a', 'delivered_ids': [],
        'companion_ack': {
            'receipt_id': prepared['companion_receipt_id'], 'success': True,
            'delivered_ids': ['memo:memo-a'], 'query_hash': hashlib.sha256(b'Synthetic question').hexdigest(),
        },
    }
    first = client.post('/v1/host/deliveries', json=body)
    assert first.status_code == 200 and first.json()['companion_status'] == 'acknowledged'
    assert memos.get('memo-a')['reminder_count'] == 1
    retry = client.post('/v1/host/deliveries', json=body)
    assert retry.status_code == 200 and retry.json()['companion_status'] == 'duplicate'
    assert memos.get('memo-a')['reminder_count'] == 1


def test_companion_failed_turn_releases_claim_and_two_windows_do_not_both_get_memo(deployment):
    settings, client = deployment
    client.patch('/v1/settings', json={'features': {'memos': True}}).raise_for_status()
    memos = ReminderStore({'serein_database': settings.database})
    memos.create(title='Global memo', content='Claimed by one window', channel='global', reminder_id='global-memo')
    with patch('serein.application.Services.recall', return_value={'cards': [], 'selected_refs': [], 'context': ''}):
        first = client.post('/api/hook/recall', json={'query': 'q1', 'session_id': 'a', 'max_notes': 0, 'companion': True}).json()
        second = client.post('/api/hook/recall', json={'query': 'q2', 'session_id': 'b', 'max_notes': 0, 'companion': True}).json()
    assert first['companion_ids'] == ['memo:global-memo']
    assert second['companion_ids'] == []
    failed = client.post('/v1/host/deliveries', json={
        'receipt_id': 'host:companion-fail', 'window_id': 'a', 'delivered_ids': [],
        'companion_ack': {'receipt_id': first['companion_receipt_id'], 'success': False,
                          'delivered_ids': [], 'query_hash': hashlib.sha256(b'q1').hexdigest()},
    })
    assert failed.status_code == 200 and failed.json()['companion_status'] == 'released'
    assert memos.get('global-memo')['reminder_count'] == 0
    with patch('serein.application.Services.recall', return_value={'cards': [], 'selected_refs': [], 'context': ''}):
        retry = client.post('/api/hook/recall', json={'query': 'q3', 'session_id': 'c', 'max_notes': 0, 'companion': True}).json()
    assert retry['companion_ids'] == ['memo:global-memo']


def test_companion_receipt_query_binding_and_edited_memo_are_safe(deployment):
    settings, client = deployment
    client.patch('/v1/settings', json={'features': {'memos': True}}).raise_for_status()
    memos = ReminderStore({'serein_database': settings.database})
    memos.create(title='Editable', content='before', channel='session', session_id='w', reminder_id='editable', repeat_rule='once')
    with patch('serein.application.Services.recall', return_value={'cards': [], 'selected_refs': [], 'context': ''}):
        prepared = client.post('/api/hook/recall', json={'query': 'original', 'session_id': 'w', 'max_notes': 0, 'companion': True}).json()
    memos.update('editable', content='after')
    ack = client.post('/v1/host/deliveries', json={
        'receipt_id': 'host:edited', 'window_id': 'w', 'delivered_ids': [],
        'companion_ack': {'receipt_id': prepared['companion_receipt_id'], 'success': True,
                          'delivered_ids': ['memo:editable'], 'query_hash': hashlib.sha256(b'wrong').hexdigest()},
    })
    assert ack.status_code == 409
    assert memos.get('editable')['reminder_count'] == 0
    ack = client.post('/v1/host/deliveries', json={
        'receipt_id': 'host:edited-ok', 'window_id': 'w', 'delivered_ids': [],
        'companion_ack': {'receipt_id': prepared['companion_receipt_id'], 'success': True,
                          'delivered_ids': ['memo:editable'], 'query_hash': hashlib.sha256(b'original').hexdigest()},
    })
    assert ack.status_code == 200
    assert ack.json()['companion_status'] == 'stale'
    assert memos.get('editable')['reminder_count'] == 0


def test_same_window_out_of_order_ack_advances_actual_round_without_rolling_back(deployment):
    settings, client = deployment
    client.patch('/v1/settings', json={'features': {'memos': True}}).raise_for_status()
    memos = ReminderStore({'serein_database': settings.database})
    memos.create(title='Single claim', content='Round-bound', channel='session', session_id='window',
                 reminder_id='round-memo', repeat_rule='every_n_rounds', interval_rounds=5)
    with patch('serein.application.Services.recall', return_value={'cards': [], 'selected_refs': [], 'context': ''}):
        first = client.post('/api/hook/recall', json={
            'query': 'first', 'session_id': 'window', 'max_notes': 0, 'companion': True,
        }).json()
        second = client.post('/api/hook/recall', json={
            'query': 'second', 'session_id': 'window', 'max_notes': 0, 'companion': True,
        }).json()
    assert first['companion_ids'] == ['memo:round-memo']
    assert second['companion_ids'] == []

    def acknowledge(prepared, label):
        return client.post('/v1/host/deliveries', json={
            'receipt_id': 'host:' + label, 'window_id': 'window', 'delivered_ids': [],
            'companion_ack': {
                'receipt_id': prepared['companion_receipt_id'], 'success': True,
                'delivered_ids': prepared['companion_ids'],
                'query_hash': hashlib.sha256(prepared['query'].encode()).hexdigest(),
            },
        })

    second_ack = acknowledge(second, 'second')
    first_ack = acknowledge(first, 'first')
    assert second_ack.status_code == first_ack.status_code == 200
    assert second_ack.json()['companion_status'] == 'acknowledged'
    assert first_ack.json()['companion_status'] == 'acknowledged'
    memo = memos.get('round-memo')
    assert memo['reminder_count'] == 1
    assert memo['last_reminded_round'] == 2
    with Store(settings.database, read_only=True) as store:
        row = store.conn.execute("SELECT value_json FROM background_state WHERE name='feature_round:window'").fetchone()
    assert json.loads(row[0]) == 2


def test_stale_member_in_multi_memo_ack_does_not_partially_consume(deployment):
    settings, client = deployment
    client.patch('/v1/settings', json={'features': {'memos': True}}).raise_for_status()
    memos = ReminderStore({'serein_database': settings.database})
    for key in ('memo-one', 'memo-two'):
        memos.create(title=key, content='synthetic ' + key, channel='session', session_id='window',
                     reminder_id=key, repeat_rule='once')
    with patch('serein.application.Services.recall', return_value={'cards': [], 'selected_refs': [], 'context': ''}):
        prepared = client.post('/api/hook/recall', json={
            'query': 'question', 'session_id': 'window', 'max_notes': 0, 'companion': True,
        }).json()
    assert set(prepared['companion_ids']) == {'memo:memo-one', 'memo:memo-two'}
    memos.update('memo-two', content='edited after prepare')
    response = client.post('/v1/host/deliveries', json={
        'receipt_id': 'host:multi-stale', 'window_id': 'window', 'delivered_ids': [],
        'companion_ack': {
            'receipt_id': prepared['companion_receipt_id'], 'success': True,
            'delivered_ids': prepared['companion_ids'],
            'query_hash': hashlib.sha256(b'question').hexdigest(),
        },
    })
    assert response.status_code == 200 and response.json()['companion_status'] == 'stale'
    assert memos.get('memo-one')['reminder_count'] == 0
    assert memos.get('memo-two')['reminder_count'] == 0


def test_feature_disabled_after_prepare_cannot_consume_memo(deployment):
    settings, client = deployment
    client.patch('/v1/settings', json={'features': {'memos': True}}).raise_for_status()
    memos = ReminderStore({'serein_database': settings.database})
    memos.create(title='Synthetic memo', content='Prepared then disabled', channel='session', session_id='window',
                 reminder_id='disable-me', repeat_rule='once')
    with patch('serein.application.Services.recall', return_value={'cards': [], 'selected_refs': [], 'context': ''}):
        prepared = client.post('/api/hook/recall', json={
            'query': 'question', 'session_id': 'window', 'max_notes': 0, 'companion': True,
        }).json()
    client.patch('/v1/settings', json={'features': {'memos': False}}).raise_for_status()
    response = client.post('/v1/host/deliveries', json={
        'receipt_id': 'host:feature-disabled', 'window_id': 'window', 'delivered_ids': [],
        'companion_ack': {
            'receipt_id': prepared['companion_receipt_id'], 'success': True,
            'delivered_ids': ['memo:disable-me'], 'query_hash': hashlib.sha256(b'question').hexdigest(),
        },
    })
    assert response.status_code == 200 and response.json()['companion_status'] == 'stale'
    assert memos.get('disable-me')['reminder_count'] == 0


def test_zero_id_evaluation_ack_advances_round_without_running_disabled_evaluation(deployment):
    settings, client = deployment
    client.patch('/v1/settings', json={'features': {'persona': True}}).raise_for_status()
    receipt_id = new_receipt_id()
    save_receipt(settings.database, receipt_id, 'window', {
        'companion_ids': [], 'features': {'persona': True, 'anti_retreat': False},
        'evaluation_required': True, 'query_hash': hashlib.sha256(b'question').hexdigest(),
        'memo_ids': [], 'round': 1,
    })
    client.patch('/v1/settings', json={'features': {'persona': False}}).raise_for_status()
    response = client.post('/v1/host/deliveries', json={
        'receipt_id': 'host:empty-evaluation', 'window_id': 'window', 'delivered_ids': [],
        'companion_ack': {
            'receipt_id': receipt_id, 'success': True, 'delivered_ids': [],
            'query': 'question', 'query_hash': hashlib.sha256(b'question').hexdigest(),
            'reply': 'synthetic reply', 'history': [],
        },
    })
    assert response.status_code == 200 and response.json()['companion_status'] == 'acknowledged'
    with Store(settings.database, read_only=True) as store:
        row = store.conn.execute("SELECT value_json FROM background_state WHERE name='feature_round:window'").fetchone()
        assert store.conn.execute("SELECT 1 FROM background_state WHERE name='persona_gateway_round'").fetchone() is None
    assert json.loads(row[0]) == 1


def test_companion_ack_uses_android_utf16_length_limit(deployment):
    settings, client = deployment
    client.patch('/v1/settings', json={'features': {'persona': True}}).raise_for_status()
    receipt_id = new_receipt_id()
    save_receipt(settings.database, receipt_id, 'window', {
        'companion_ids': [], 'features': {'persona': True, 'anti_retreat': False},
        'evaluation_required': True, 'query_hash': hashlib.sha256(b'question').hexdigest(),
        'memo_ids': [], 'round': 1,
    })
    response = client.post('/v1/host/deliveries', json={
        'receipt_id': 'host:utf16-limit', 'window_id': 'window', 'delivered_ids': [],
        'companion_ack': {
            'receipt_id': receipt_id, 'success': True, 'delivered_ids': [],
            'query': '🙂' * 10001, 'query_hash': hashlib.sha256(b'question').hexdigest(),
            'reply': 'synthetic reply', 'history': [],
        },
    })
    assert response.status_code == 400
    with Store(settings.database, read_only=True) as store:
        assert store.conn.execute('SELECT 1 FROM host_deliveries WHERE receipt_id=?',
                                  ('host:utf16-limit',)).fetchone() is None


def test_empty_feature_failure_ack_releases_without_memo_store_tables(deployment):
    settings, client = deployment
    receipt_id = new_receipt_id()
    save_receipt(settings.database, receipt_id, 'window', {
        'companion_ids': [], 'features': {'memos': False, 'dream_morning': False,
                                          'persona': False, 'anti_retreat': False},
        'evaluation_required': False, 'query_hash': hashlib.sha256(b'question').hexdigest(),
        'memo_ids': [], 'round': 1,
    })
    response = client.post('/v1/host/deliveries', json={
        'receipt_id': 'host:empty-failed', 'window_id': 'window', 'delivered_ids': [],
        'companion_ack': {'receipt_id': receipt_id, 'success': False, 'delivered_ids': []},
    })
    assert response.status_code == 200 and response.json()['companion_status'] == 'released'


def test_companion_recall_failure_keeps_feature_context_but_ordinary_recall_still_fails(deployment):
    settings, client = deployment
    client.patch('/v1/settings', json={'features': {'memos': True}}).raise_for_status()
    memos = ReminderStore({'serein_database': settings.database})
    memos.create(title='Synthetic memo', content='Still delivered without recall', channel='session',
                 session_id='window', reminder_id='offline-memo', repeat_rule='once')
    request = {'query': 'Synthetic question', 'session_id': 'window', 'max_notes': 1}
    with patch('serein.application.Services.recall', side_effect=RuntimeError('synthetic recall failure')):
        companion = client.post('/api/hook/recall', json={**request, 'companion': True})
        assert companion.status_code == 200, companion.text
        assert 'Still delivered without recall' in companion.json()['companion_context']
        assert companion.json()['companion_ids'] == ['memo:offline-memo']
        with pytest.raises(RuntimeError, match='synthetic recall failure'):
            client.post('/api/hook/recall', json=request)


def test_evaluation_required_needs_consent_feature_and_configured_task_model(deployment):
    settings, client = deployment
    client.patch('/v1/settings', json={'features': {'persona': True}}).raise_for_status()
    recall = {'query': 'question', 'session_id': 'window', 'max_notes': 0, 'companion': True,
              'companion_evaluation': True}
    with patch('serein.application.Services.recall', return_value={'cards': [], 'selected_refs': [], 'context': ''}):
        no_model = client.post('/api/hook/recall', json=recall).json()
    assert 'evaluation_required' not in no_model

    client.patch('/v1/settings', json={
        'models': [{'id': 'persona', 'label': 'Synthetic Persona', 'model': 'persona-model',
                    'base_url': 'http://127.0.0.1:9/v1'}],
        'assignments': {'persona': 'persona'}, 'features': {'persona': True},
    }).raise_for_status()
    # A configured persona only needs the exchange on every third completed round.
    with Store(settings.database) as db:
        db.conn.execute("INSERT INTO background_state VALUES ('persona_gateway_round','2')")
    recall.pop('companion_evaluation')
    with patch('serein.application.Services.recall', return_value={'cards': [], 'selected_refs': [], 'context': ''}):
        default = client.post('/api/hook/recall', json=recall).json()
        consented = client.post('/api/hook/recall', json={**recall, 'companion_evaluation': True}).json()
    assert 'evaluation_required' not in default
    assert consented['evaluation_required'] is True

    client.patch('/v1/settings', json={'features': {'persona': False}}).raise_for_status()
    with patch('serein.application.Services.recall', return_value={'cards': [], 'selected_refs': [], 'context': ''}):
        disabled = client.post('/api/hook/recall', json={**recall, 'companion_evaluation': True}).json()
    assert 'evaluation_required' not in disabled


def _prepare(client, question='question', window='window', **flags):
    response = client.post('/api/hook/recall', json={
        'query':question, 'session_id':window, 'max_notes':0, 'companion':True, **flags})
    response.raise_for_status()
    return response.json()


def _ack(client, turn, *, host='host:test', observation=None, **overrides):
    ack = {'receipt_id':turn['companion_receipt_id'], 'success':True, 'delivered_ids':turn['companion_ids'],
           'query_hash':hashlib.sha256(turn['query'].strip().encode()).hexdigest(), **overrides}
    return client.post('/v1/host/deliveries', json={
        'receipt_id':host, 'window_id':turn['session_id'], 'delivered_ids':[], 'companion_ack':ack,
        **({'observation':observation} if observation else {})})


def _enable(client, **flags):
    client.patch('/v1/settings', json={
        'models':[{'id':'p','label':'Test','model':'synthetic','base_url':'http://127.0.0.1:9/v1'}],
        'assignments':{'persona':'p'}, 'features':flags}).raise_for_status()


def test_only_third_completed_exchange_requests_persona_and_retry_without_text_is_safe(deployment):
    settings, client = deployment
    _enable(client, persona=True)
    engine = Mock(evaluation_interval_rounds=3, update_from_exchange=AsyncMock())
    with patch('serein.chat_features.persona_engine', return_value=engine):
        for n in range(1, 7):
            turn = _prepare(client, '  round 🦊 '+str(n)+'  ', companion_evaluation=True)
            assert turn.get('evaluation_required', False) == (n % 3 == 0)
            # On the sixth turn the host withdrew permission while offline.
            extra = dict(query=turn['query'], reply='private answer', history=[]) if n == 3 else {}
            assert _ack(client, turn, host=str(n), **extra).json()['companion_status'] == 'acknowledged'
            assert _ack(client, turn, host=str(n)).json()['companion_status'] == 'duplicate'
    engine.update_from_exchange.assert_awaited_once()
    assert engine.update_from_exchange.await_args.args[1:] == ('round 🦊 3', 'private answer')
    with Store(settings.database, read_only=True) as db:
        assert db.conn.execute("SELECT value_json FROM background_state WHERE name='persona_gateway_round'").fetchone()[0] == '6'
        assert all('private answer' not in line for line in db.conn.iterdump())


@pytest.mark.parametrize('upload_first', [True, False])
def test_upload_owns_persona_independently_of_hook_arrival(deployment, upload_first):
    settings, client = deployment
    _enable(client, persona=True, anti_retreat=True)
    window = 'orangechat:synthetic:chat'
    persona = Mock(evaluation_interval_rounds=3, update_from_exchange=AsyncMock())
    with (patch('serein.chat_features.persona_engine', return_value=persona),
          patch('serein.chat_features.evaluate_retreat', new_callable=AsyncMock) as retreat):
        for i in range(3):
            q, reply = f'question {i}', f'answer {i}'
            turn = _prepare(client, q, window, companion_evaluation=True, persona_via_upload=True)
            assert turn['evaluation_required']
            def upload():
                for role,text in [('user', q), ('assistant', reply)]:
                    body = {'source':'orangechat', 'session_id':window, 'conversation_id':'chat',
                            'events':[{'role':role,'text':text,'source_event_id':f'{i}:{role}'}]}
                    assert client.post('/api/ingest-raw',json=body).json()['inserted']==1
                    assert client.post('/api/ingest-raw',json=body).json()['duplicate']==1
            if upload_first:
                upload()
            assert _ack(client, turn, host=str(i), query=q, reply=reply, history=[]).status_code == 200
            if not upload_first:
                upload()
    assert [call.args[5] for call in retreat.await_args_list] == [1,2,3]
    persona.update_from_exchange.assert_awaited_once()
    assert persona.update_from_exchange.await_args.args == (window,'question 2','answer 2')
    with Store(settings.database, read_only=True) as db:
        assert not db.conn.execute("SELECT 1 FROM background_state WHERE name='persona_gateway_round'").fetchone()


def test_failed_or_intermediate_observation_does_not_consume_and_legacy_ack_still_works(deployment):
    settings, client = deployment
    _enable(client, memos=True)
    memos = ReminderStore({'serein_database':settings.database})
    memos.create(title='Test', content='one', reminder_id='one', repeat_rule='once')
    turn = _prepare(client)
    meta = {'version':1,'created_at':'2026-01-01T06:00:00Z','recall_status':'empty','request_status':'incomplete'}
    assert 'companion_status' not in _ack(client, turn, host='tool', observation=meta).json()
    assert _prepare(client)['companion_ids'] == []
    assert _ack(client, turn, host='cancel', observation={**meta,'request_status':'interrupted'}).json()['companion_status']=='released'
    again = _prepare(client)
    assert again['companion_ids'] == ['memo:one']
    assert _ack(client, again, host='old', query_hash='', query=' question ',reply='old reply',history=[]).json()['companion_status']=='acknowledged'
    assert memos.get('one')['reminder_count']==1
    assert 'old reply' not in client.get('/v1/host/deliveries').text


def test_misbound_ack_does_not_consume_or_steal_claim(deployment):
    settings, client = deployment
    _enable(client, memos=True)
    memos = ReminderStore({'serein_database':settings.database})
    memos.create(title='global', content='test', reminder_id='global',repeat_rule='once')
    old = _prepare(client)
    assert _ack(client, {**old, 'session_id':'wrong'}).status_code == 409
    assert _ack(client, old, delivered_ids=['memo:fake']).status_code == 400
    assert _ack(client, old, query='different').status_code == 409
    with Store(settings.database) as db:
        db.conn.execute('UPDATE companion_reminder_claims SET expires_at=0')
    other = _prepare(client, window='other')
    assert other['companion_ids']==['memo:global']
    assert _ack(client, old).json()['companion_status']=='stale'
    assert memos.get('global')['reminder_count']==0
    assert _ack(client, other, host='new').json()['companion_status']=='acknowledged'
    assert _ack(client, other, host='new', success=False, delivered_ids=[]).status_code==409
    assert memos.get('global')['reminder_count']==1


def test_long_memo_cannot_hide_other_blocks_or_hold_claims(deployment):
    settings, client = deployment
    _enable(client, memos=True, current_time=True)
    memos = ReminderStore({'serein_database':settings.database})
    for name, content in [('huge', '🦊'*6100), ('small','small content')]:
        memos.create(title=name,content=content,reminder_id=name,repeat_rule='once')
    sim = _prepare(client, simulation=True)
    assert not sim.get('companion_receipt_id')
    turn = _prepare(client)
    assert turn['companion_ids']==['memo:small'] and turn['ambient_context']
    assert '🦊' not in turn['additional_context']
    assert len(turn['additional_context'].encode('utf-16-le')) <= 24000
    with Store(settings.database, read_only=True) as db:
        assert [row[0] for row in db.conn.execute('SELECT reminder_id FROM companion_reminder_claims')]==['small']
    assert _ack(client, turn).json()['companion_status']=='acknowledged'
    assert memos.get('huge')['reminder_count']==0
    assert memos.get('small')['reminder_count']==1


def test_dream_edit_and_stale_retreat_do_not_confirm_other_versions(deployment):
    from datetime import datetime
    from serein.compat.dreams import Dreams
    from serein.chat_features import morning_dream
    from serein.core.store import encode
    import time
    settings,client=deployment
    _enable(client, dream_morning=True, anti_retreat=True)
    meta={'dream_id':'dream_once','generated_at':'2030-01-01T04:00:00+08:00','surfaced':False}
    with Store(settings.database) as db:
        Dreams.save_record(db, meta, 'before')
        db.conn.execute("INSERT INTO background_state VALUES ('anti_retreat:window',?)",
            (encode({'pending':{'id':'old','round':1,'nudge':'old nudge','created_at':time.time()}}),))
    with patch('serein.chat_features.morning_dream',
               side_effect=lambda db,state:morning_dream(db,state,datetime.fromisoformat('2030-01-01T06:00:00+08:00'))):
        turn=_prepare(client)
        assert set(turn['companion_ids'])=={'dream:dream_once','anti_retreat:old'}
        assert 1 <= turn['companion_ttl_seconds'] <= 600
        prefix = turn['companion_context'].encode('utf-16-le')[:2*turn['anti_retreat_start_utf16']].decode('utf-16-le')
        assert prefix.endswith('before') and 'old nudge' not in prefix
        with Store(settings.database) as db:
            Dreams.save_record(db, meta, 'after')
        assert _ack(client,turn).json()['companion_status']=='stale'
        fresh=_prepare(client)
        assert 'after' in fresh['companion_context'] and 'old nudge' in fresh['companion_context']
        with Store(settings.database) as db:
            db.conn.execute("UPDATE background_state SET value_json=json_set(value_json,'$.pending.id','new') WHERE name='anti_retreat:window'")
        assert _ack(client,fresh,host='changed').json()['companion_status']=='stale'
        final=_prepare(client)
        assert 'dream:dream_once' in final['companion_ids'] and 'anti_retreat:new' in final['companion_ids']
        assert _ack(client, final, host='done').json()['companion_status']=='acknowledged'
        assert _prepare(client)['companion_ids']==[]


def test_prepare_failure_and_receipt_expiry_release_claims(deployment):
    settings,client=deployment
    _enable(client,memos=True,current_time=True)
    memos=ReminderStore({'serein_database':settings.database})
    memos.create(title='one',content='data',reminder_id='one')
    with patch('serein.hook_companion.save_receipt',side_effect=RuntimeError('test')):
        broken=_prepare(client)
    assert broken['ambient_context'] and not broken['companion_receipt_id'] and not broken['companion_ids']
    old=_prepare(client)
    assert old['companion_ids']==['memo:one']
    with Store(settings.database) as db:
        db.conn.execute("UPDATE hook_companion_receipts SET created_at=0")
    assert _ack(client,old).json()['companion_status']=='expired'
    assert _prepare(client)['companion_ids']==['memo:one']


def test_overlapping_prepares_recover_due_persona_without_preserving_text(deployment):
    settings, client = deployment
    _enable(client, persona=True)
    with Store(settings.database) as store:
        store.conn.execute("INSERT INTO background_state VALUES ('persona_gateway_round','1')")
    a, b = [_prepare(client, question=q, companion_evaluation=True) for q in ('a','b')]
    assert not any(t.get('evaluation_required') for t in (a,b))
    for t in (b,a):
        assert _ack(client, t, host=t['query']).json()['companion_status']=='acknowledged'
    engine = Mock(evaluation_interval_rounds=3, update_from_exchange=AsyncMock())
    with patch('serein.chat_features.persona_engine', return_value=engine):
        c, d = [_prepare(client, question=q, companion_evaluation=True) for q in ('c','d')]
        for t in (c,d):
            assert t.get('evaluation_required')
            _ack(client, t, host=t['query'], query=t['query'], reply='fresh answer', history=[]).raise_for_status()
    engine.update_from_exchange.assert_awaited_once()
    assert engine.update_from_exchange.await_args.args[1:] == ('c','fresh answer')


def test_gateway_and_hook_share_round_counter_and_skip_a_claimed_memo(deployment):
    import asyncio
    from serein.chat_features import prepare, delivered, current_round
    settings, client = deployment
    _enable(client, memos=True)
    memos=ReminderStore({'serein_database':settings.database})
    memos.create(title='one',content='data',reminder_id='one')
    hook=_prepare(client)
    text, gateway=asyncio.run(prepare(settings.database,'window','gateway',[]))
    assert not text and not gateway['memo_ids']
    delivered(settings.database,'window',gateway)
    assert _ack(client,hook).json()['companion_status']=='acknowledged'
    assert current_round(settings.database,'window')==2 and memos.get('one')['reminder_count']==1
