import pytest
from unittest.mock import patch

from serein.compat.memo_store import ReminderStore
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
            'delivered_ids': ['memo:memo-a'], 'query': 'Synthetic question', 'reply': 'Synthetic answer',
            'history': [],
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
                          'delivered_ids': [], 'query': 'q1', 'reply': '', 'history': []},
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
                          'delivered_ids': ['memo:editable'], 'query': 'wrong', 'reply': 'answer', 'history': []},
    })
    assert ack.status_code == 400
    assert memos.get('editable')['reminder_count'] == 0
    ack = client.post('/v1/host/deliveries', json={
        'receipt_id': 'host:edited-ok', 'window_id': 'w', 'delivered_ids': [],
        'companion_ack': {'receipt_id': prepared['companion_receipt_id'], 'success': True,
                          'delivered_ids': ['memo:editable'], 'query': 'original', 'reply': 'answer', 'history': []},
    })
    assert ack.status_code == 200
    assert memos.get('editable')['reminder_count'] == 0
