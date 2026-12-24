"""Projection failures recover on background ticks without visiting a page."""
import asyncio

import httpx
import pytest

from serein.core.store import Store
from serein.import_tagging import process as tag
from serein.recall.index_safety import IndexBlocked, index_status
from serein.recall.worker import update_pending
from test_arc_linking import setup as arc_setup
from test_index_safety import indexed
from test_tagging_entities import settings, response
from test_cue_no_auto_retry import Binder, Embedding, materials


def test_failed_tagging_recovers_and_other_memories_continue(settings, monkeypatch):
    clock = [1000.0]
    monkeypatch.setattr('time.time', lambda: clock[0])
    with Store(settings.database) as store:
        store.create('first', 'scene', 'First', 'First body')
        store.create('second', 'scene', 'Second', 'Second body')
    calls = []
    async def complete(model, payload):
        calls.append(payload)
        if len(calls) == 1:
            raise httpx.ReadTimeout('synthetic')
        return response({'domain': None, 'entities': []})
    monkeypatch.setattr('serein.model_runtime.complete', complete)
    asyncio.run(tag(settings.database))
    asyncio.run(tag(settings.database))
    assert len(calls) == 2
    clock[0] += 21601
    asyncio.run(tag(settings.database))
    with Store(settings.database) as store:
        assert [row[0] for row in store.conn.execute('SELECT status FROM import_tag_jobs ORDER BY document_id')] == ['done', 'done']


def test_existing_arc_error_recovers_without_explicit_retry(tmp_path, monkeypatch):
    from serein.arc_linking import process
    clock = [1000.0]
    monkeypatch.setattr('time.time', lambda: clock[0])
    settings, identifier = arc_setup(tmp_path)
    with Store(settings.database) as store:
        store.conn.execute("UPDATE pipeline_arc_links SET status='error',attempts=4 WHERE event_id=?", (identifier,))
    async def decide(payload):
        return {'action': 'attach', 'arc_key': 'arc:rain-garden', 'reason': 'Synthetic'}
    clock[0] += 21601
    result = asyncio.run(process(settings, invoke_model=decide))
    assert result['status'] == 'linked'


def test_index_recovers_after_three_failures_without_manual_reset(indexed, monkeypatch):
    from serein.adapters.embedding import EmbeddingTransientError
    settings, client = indexed
    clock = [1000.0]
    monkeypatch.setattr('time.time', lambda: clock[0])
    client.error = EmbeddingTransientError('synthetic')
    for _ in range(4):
        with pytest.raises(IndexBlocked):
            update_pending(settings, client=client, background_poll=True)
        state = index_status(settings.database)
        assert state['retry_at'] is not None
        clock[0] = state['retry_at']
    client.error = None
    assert update_pending(settings, client=client, background_poll=True)['updated'] == 18
    assert index_status(settings.database)['pending'] == 0


def test_cue_binding_recovers_on_later_tick_after_restart(tmp_path, monkeypatch):
    from serein.recall.germany.memory_recall.cue_passage_shadow import CuePassageShadowIndex
    clock = [1000.0]
    monkeypatch.setattr('time.time', lambda: clock[0])
    binder = Binder()
    scenes, passages = materials()
    config = {'state_dir': str(tmp_path)}
    async def run():
        index = CuePassageShadowIndex(config, Embedding(), binder=binder)
        assert (await index.sync(scenes=scenes, passages_by_owner=passages))['failed_scenes']
        clock[0] += 21601
        binder.fail = False
        restarted = CuePassageShadowIndex(config, Embedding(), binder=binder)
        result = await restarted.sync(scenes=scenes, passages_by_owner=passages)
        assert result['bound'] == 1
        assert binder.calls == 2
    asyncio.run(run())


def test_background_prepares_saved_embedding_without_opening_settings(settings, monkeypatch):
    import json
    from serein.deployment import save_settings
    from serein.configured_models import effective_settings, memory_ready
    from serein.recall.index import Search
    save_settings(settings.database, {'assignments': {'embedding': 'tagger', 'reranker': 'tagger'}})
    with Store(settings.database) as store:
        store.create('automatic', 'event', 'Synthetic', 'Automatically indexed body')
        store.conn.execute('INSERT INTO index_outbox(document_id) VALUES (?)', ('automatic',))
    original = httpx.Client
    def handle(request):
        payload = json.loads(request.content)
        inputs = payload['input']
        count = len(inputs) if isinstance(inputs, list) else 1
        return httpx.Response(200, json={'model': 'synthetic', 'data': [
            {'index': index, 'embedding': [1., 0.]} for index in range(count)]})
    monkeypatch.setattr(httpx, 'Client', lambda **options: original(transport=httpx.MockTransport(handle), **options))
    result = update_pending(settings, background_poll=True)
    assert result['updated'] == 1
    assert memory_ready(settings)
    with Search(settings.database, effective_settings(settings).index) as search:
        assert search.conn.execute('SELECT 1 FROM vectors WHERE id=?', ('automatic',)).fetchone()


def test_small_edit_to_imported_scene_refreshes_tagging_without_rewriting_body(settings, monkeypatch):
    from serein.imports import initialize_imports
    from serein.core.store import digest
    initialize_imports(settings.database)
    with Store(settings.database) as store:
        store.create('edited', 'scene', 'Edited title', 'The corrected body.',
                     metadata={'operit_original': {}, 'scene_cues': ['corrected']})
        store.conn.execute("INSERT INTO import_tag_jobs(document_id,body_hash,upload_id) VALUES (?,?,'')",
                           ('edited', digest('The previous body.')))
    async def complete(model, payload):
        return response({'domain': None, 'entities': []})
    monkeypatch.setattr('serein.model_runtime.complete', complete)
    asyncio.run(tag(settings.database))
    with Store(settings.database) as store:
        doc = store.read('edited')
        assert doc['body_md'] == 'The corrected body.'
        assert doc['metadata']['tagged_entities'] == []
        assert store.conn.execute('SELECT status FROM import_tag_jobs WHERE document_id=?', ('edited',)).fetchone()[0] == 'done'


def test_refill_failure_keeps_prepared_recall_available(settings, monkeypatch):
    import json
    from serein.deployment import save_settings
    from serein.configured_models import prepare_selected, memory_ready
    save_settings(settings.database, {'assignments': {'embedding': 'tagger', 'reranker': 'tagger'}})
    original = httpx.Client
    failed = [False]
    def handle(request):
        if failed[0]:
            return httpx.Response(503)
        payload = json.loads(request.content)
        count = len(payload['input']) if isinstance(payload['input'], list) else 1
        return httpx.Response(200, json={'model': 'synthetic', 'data': [
            {'index': index, 'embedding': [1., 0.]} for index in range(count)]})
    monkeypatch.setattr(httpx, 'Client', lambda **options: original(transport=httpx.MockTransport(handle), **options))
    prepare_selected(settings)
    assert memory_ready(settings)
    failed[0] = True
    with pytest.raises(IndexBlocked):
        prepare_selected(settings)
    assert memory_ready(settings)

def test_bad_embedding_input_isolated_and_retried_without_any_new_writes(indexed, monkeypatch):
    from serein.adapters.embedding import EmbeddingPermanentError
    from serein.recall.index import Search
    settings, client = indexed
    clock = [1000.0]
    monkeypatch.setattr('time.time', lambda: clock[0])
    original = client.documents
    def reject_one(texts):
        if 'Synthetic body 0' in texts:
            error = EmbeddingPermanentError('oversize')
            error.status_code = 413
            raise error
        return original(texts)
    client.documents = reject_one
    result = update_pending(settings, client=client, background_poll=True)
    assert result['updated'] == 17 and result['remaining'] == 1
    with Search(settings.database, settings.index) as search:
        assert {row[0] for row in search.conn.execute('SELECT id FROM vectors')} == {f'e{i:02}' for i in range(1,18)}
    client.documents = original
    assert update_pending(settings, client=client, background_poll=True)['updated'] == 0
    clock[0] += 21601
    assert update_pending(settings, client=client, background_poll=True)['remaining'] == 0
    assert client.calls[-1] == ['Synthetic body 0']


def test_first_automatic_preparation_isolates_rejected_document(settings, monkeypatch):
    import json
    from serein.deployment import save_settings
    from serein.configured_models import effective_settings, memory_ready
    from serein.recall.index import Search
    save_settings(settings.database, {'assignments': {'embedding': 'tagger', 'reranker': 'tagger'}})
    with Store(settings.database) as store:
        for key in ('accepted','rejected'):
            store.create(key, 'event', 'Synthetic', key)
    original = httpx.Client
    def handle(request):
        inputs = json.loads(request.content)['input']
        if isinstance(inputs, list) and 'rejected' in inputs:
            return httpx.Response(413)
        count = len(inputs) if isinstance(inputs, list) else 1
        return httpx.Response(200, json={'model': 'synthetic', 'data': [
            {'index': i, 'embedding': [1., 0.]} for i in range(count)]})
    monkeypatch.setattr(httpx, 'Client', lambda **options: original(transport=httpx.MockTransport(handle), **options))
    result = update_pending(settings, background_poll=True)
    assert result['updated'] == 1 and result['remaining'] == 1
    assert memory_ready(settings)
    with Search(settings.database, effective_settings(settings).index) as search:
        assert [row[0] for row in search.conn.execute('SELECT id FROM vectors')] == ['accepted']


def test_legacy_cue_retry_does_not_depend_on_new_index_outbox_rows(indexed, monkeypatch):
    from dataclasses import replace
    from serein.recall import legacy_indexes
    settings, client = indexed
    monkeypatch.setattr('serein.compat.entity_scope.update_scope', lambda settings: [])
    settings = replace(settings, background={'germany_config_file': 'test'},
                       recall={'germany_policy_file': 'test'}, embedding={'endpoint': 'test'})
    clock = [1000.]
    monkeypatch.setattr('time.time', lambda: clock[0])
    calls = []
    async def refresh(settings):
        calls.append(1)
        return {'cues': {'failed_scenes': ['first'] if len(calls) == 1 else []}}
    monkeypatch.setattr(legacy_indexes, 'refresh', refresh)
    assert update_pending(settings, client=client)['remaining'] == 0
    assert update_pending(settings, client=client)['updated'] == 0
    assert len(calls) == 1
    clock[0] += 301
    assert update_pending(settings, client=client)['updated'] == 0
    assert len(calls) == 2
    clock[0] += 301
    update_pending(settings, client=client)
    assert len(calls) == 2


def test_enabling_passages_queues_history_once_and_does_not_duplicate_edits(settings):
    from serein.deployment import save_settings
    with Store(settings.database) as store:
        for key in ('old','edited'):
            store.create(key,'scene',key,'An existing memory.')
        store.conn.execute("INSERT INTO index_outbox(document_id) VALUES ('edited')")
    save_settings(settings.database,{'recall':{'passages_enabled':True}})
    with Store(settings.database) as store:
        assert sorted(r[0] for r in store.conn.execute('SELECT document_id FROM index_outbox'))==['edited','old']
        store.conn.execute('DELETE FROM index_outbox')
    save_settings(settings.database,{'recall':{'passages_enabled':True}})
    with Store(settings.database) as store:
        assert store.conn.execute('SELECT count(*) FROM index_outbox').fetchone()[0]==0


def test_saved_model_can_start_an_index_without_static_toml_path(settings,monkeypatch):
    from dataclasses import replace
    from serein.application import Application
    from serein.deployment import save_settings
    settings=replace(settings,index=None)
    application=Application(settings)
    assert 'index' in application.contributions.jobs
    with Store(settings.database) as store:
        store.create('existing','scene','Existing','An existing memory.')
        store.conn.execute("INSERT INTO index_outbox(document_id) VALUES ('existing')")
    assert update_pending(settings,background_poll=True)['status']=='pending'
    save_settings(settings.database,{'assignments':{'embedding':'tagger'}})
    configured=[]
    def prepare(settings,**kwargs):
        configured.append(True)
        raise httpx.ConnectTimeout('synthetic')
    monkeypatch.setattr('serein.configured_models.prepare_selected',prepare)
    with pytest.raises(IndexBlocked):
        update_pending(settings,background_poll=True)
    assert configured==[True]


def test_idle_tagging_does_not_rescan_all_history_every_poll(indexed, monkeypatch):
    from serein import import_tagging
    from serein.recall import legacy_indexes
    settings, _ = indexed
    calls, ticks = [], []
    async def process(database):
        ticks.append(1)
    async def refresh(selected):
        calls.append(len(ticks))
        return {'cues':{'failed_scenes':[]}}
    async def sleep(_):
        if len(ticks)==3:
            settings.index.touch()
            import os
            stamp=settings.index.stat().st_mtime+60
            os.utime(settings.index,(stamp,stamp))
        if len(ticks)>=6:
            raise asyncio.CancelledError
    monkeypatch.setattr(import_tagging,'process',process)
    monkeypatch.setattr('serein.configured_models.memory_ready',lambda settings:True)
    monkeypatch.setattr(legacy_indexes,'refresh',refresh)
    monkeypatch.setattr(import_tagging.asyncio,'sleep',sleep)
    with pytest.raises(asyncio.CancelledError):
        asyncio.run(import_tagging.run(settings))
    assert calls==[1,4]


def test_legacy_cue_attempt_from_before_upgrade_wakes_with_empty_index_queue(indexed, monkeypatch):
    import sqlite3
    from dataclasses import replace
    from contextlib import closing
    from serein.recall import legacy_indexes
    settings, client=indexed
    assert update_pending(settings,client=client)['remaining']==0
    settings=replace(settings,background={'germany_config_file':'test'},
                     recall={'germany_policy_file':'test'},embedding={'endpoint':'test'})
    with closing(sqlite3.connect(settings.index.with_name('memory_cue_passage_embeddings.sqlite'))) as conn,conn:
        conn.execute('CREATE TABLE memory_cue_passage_attempts(scene_id TEXT)')
        conn.execute("INSERT INTO memory_cue_passage_attempts VALUES ('old')")
    calls=[]
    async def refresh(settings):
        calls.append(1)
        return {'cues':{'failed_scenes':['old']}}
    monkeypatch.setattr(legacy_indexes,'refresh',refresh)
    for _ in range(3):
        update_pending(settings,client=client)
    assert calls==[1]
