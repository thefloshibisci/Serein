"""Recall work stays bounded without caching stale visibility or scope results."""

import time

from serein.core import Store
from serein.core.reader import Reader
from serein.recall.rendering import _arcs
from serein.recall.typed_surface import scope_members
from test_diary_import import diary_snapshot
from test_reader import read_database
from test_personal_recall import birthday_recall


def paged_scope_members(reader):
    """Previous implementation, for semantic and query-count comparison."""
    result = {}
    for row in reader.store.conn.execute("SELECT id FROM documents WHERE kind='narrative' AND lifecycle='active'"):
        doc = reader.store.read(row['id'])
        key = doc['metadata'].get('legacy_registry', doc['metadata']).get('arc_key')
        if not key:
            continue
        refs, offset = set(), 0
        while True:
            page = reader.materials(row['id'], offset=offset, limit=100)
            refs.update((m['kind'], m['id']) for m in page['items'] if m['selection'] == 'selected'
                        and m['kind'] in ('event', 'scene') and m['object']['readable'])
            if page['next_offset'] is None:
                break
            offset = page['next_offset']
        result[key] = refs
    return result


def test_scope_members_match_reader_without_reading_notebook_bodies(read_database, monkeypatch):
    with Reader(read_database) as reader:
        expected = paged_scope_members(reader)
        original = reader.read

        def canonical_only(identifier, **kwargs):
            assert kwargs.get('kind') in ('event', 'scene')
            return original(identifier, **kwargs)

        monkeypatch.setattr(reader, 'read', canonical_only)
        assert scope_members(reader) == expected == {'arc_a': {('scene', 'scene_a'), ('event', 'event_a')}}
        with Store(read_database) as store:
            store.set_lifecycle('scene_a', 'deleted')
        assert scope_members(reader) == {'arc_a': {('event', 'event_a')}}


def test_shared_scope_members_are_read_once_and_pages_are_not_rebuilt(tmp_path):
    database = tmp_path / 'scope.db'
    with Store(database) as store:
        for i in range(105):
            store.create(f'scene_{i}', 'scene', 'A scene', 'Memory body')
        for arc in ('a', 'b'):
            store.create(arc, 'narrative', arc, 'Story', metadata={'arc_key': arc})
            store.conn.executemany("INSERT INTO narrative_materials VALUES (?,1,'fixture','scene',?,'linked','{}')",
                                   [(arc, f'scene_{i}') for i in range(105)])
    measurements = []
    with Reader(database) as reader:
        for implementation in (paged_scope_members, scope_members):
            statements = []
            reader.store.conn.set_trace_callback(statements.append)
            started = time.perf_counter()
            result = implementation(reader)
            measurements.append((result, len(statements), time.perf_counter() - started))
        reader.store.conn.set_trace_callback(None)
    before, after = measurements
    assert before[0] == after[0]
    assert after[1] < before[1] * .6
    print(f'\nscope: SQL {before[1]} -> {after[1]}; seconds {before[2]:.4f} -> {after[2]:.4f}')


def test_arc_menu_skips_unrelated_material_reads_and_keeps_output(read_database, monkeypatch):
    with Store(read_database) as store:
        store.create('unrelated', 'narrative', 'Unrelated', 'Story', metadata={'arc_key': 'other'})
        store.conn.execute("INSERT INTO narrative_materials VALUES ('unrelated',1,'fixture','upload','upload_a','linked','{}')")
    with Reader(read_database) as reader:
        expected = _arcs(reader, [{'id': 'scene_a'}])
        original = reader.materials
        calls = []

        def materials(identifier, **kwargs):
            calls.append(identifier)
            return original(identifier, **kwargs)

        monkeypatch.setattr(reader, 'materials', materials)
        assert _arcs(reader, [{'id': 'scene_a', 'kind': 'scene'}]) == expected
        assert calls == ['narrative_a']
        # Appended membership remains eligible even without an authored reference.
        with Store(read_database) as store:
            store.conn.execute("INSERT INTO event_arc_links VALUES ('other','event_a','fixture','{}')")
        calls.clear()
        by_owner, menus = _arcs(reader, [{'id': 'event_a', 'kind': 'event'}])
        assert {row['arc_key'] for row in by_owner['event_a']} == {'arc_a', 'other'}
        assert 'other' in menus and 'unrelated' in calls


def test_automatic_recall_ranks_once_and_queries_entities_once(birthday_recall, monkeypatch):
    from serein.recall import typed_surface
    from serein.recall.germany.memory_recall import typed_candidate_shadow
    from serein.recall.germany.memory_recall.observed_entities import ObservedEntityShadowIndex

    engine, _, scored = birthday_recall
    freshness_calls, entity_calls = [], []
    rank = typed_surface.rerank_lane_with_freshness
    entities = ObservedEntityShadowIndex.owner_query_matches

    def rank_once(rows, **kwargs):
        freshness_calls.append(True)
        return rank(rows, **kwargs)

    def query_entities(self, query, **kwargs):
        entity_calls.append(kwargs)
        return entities(self, query, **kwargs)

    def unused_pool(*args, **kwargs):
        raise AssertionError('Automatic recall must not build the retired type-quota pool')

    monkeypatch.setattr(typed_surface, 'rerank_lane_with_freshness', rank_once)
    monkeypatch.setattr(typed_candidate_shadow, 'balanced_typed_pool', unused_pool)
    monkeypatch.setattr(ObservedEntityShadowIndex, 'owner_query_matches', query_entities)
    result = engine.run('还记得你的生日吗？', method='semantic', min_cosine=.5, user_utterance=True)
    assert result['selected_refs'] == ['scene:assistant_birthday']
    assert len(scored) == len(freshness_calls) == 1
    assert len(entity_calls) == 1
    assert entity_calls[0]['limit'] == 100


def test_scope_rejection_does_not_query_candidate_entities(birthday_recall, monkeypatch):
    from serein.recall.germany.memory_recall.observed_entities import ObservedEntityShadowIndex

    engine, _, scored = birthday_recall

    def unexpected(*args, **kwargs):
        raise AssertionError('A blocked scope must not query candidate entities')

    monkeypatch.setattr(ObservedEntityShadowIndex, 'owner_query_matches', unexpected)
    result = engine.run('还记得吗？', method='semantic', min_cosine=.5, user_utterance=True)
    assert result['status'] == 'skipped' and scored == []


def test_signal_readers_share_config_only_within_request(birthday_recall, monkeypatch):
    from serein.recall import legacy_indexes
    engine, _, _ = birthday_recall
    real = legacy_indexes.config
    calls = []
    def config(settings):
        calls.append(settings)
        return real(settings)
    monkeypatch.setattr(legacy_indexes, 'config', config)
    for number in (1, 2):
        result = engine.run('还记得你的生日吗？', method='semantic', min_cosine=.5, user_utterance=True)
        assert result['selected_refs'] == ['scene:assistant_birthday']
        assert len(calls) == number


def test_entity_batch_preserves_kind_id_pairs_and_longest_match(tmp_path):
    import sqlite3
    from contextlib import closing
    from serein.recall.germany.memory_recall.observed_entities import ObservedEntityShadowIndex

    index = ObservedEntityShadowIndex({'state_dir': str(tmp_path)})
    with closing(sqlite3.connect(index.db_path)) as db, db:
        db.execute('CREATE TABLE observed_entities(owner_kind,owner_id,entity_key,entity_text,'
                   'occurrence_count,source_count,confidence_basis,scope_eligible)')
        db.executemany('INSERT INTO observed_entities VALUES (?,?,?,?,2,1,"fixture",0)', [
            ('scene','s1','fruit','草莓'), ('event','e1','cake','草莓蛋糕'),
            ('scene','e1','cake','草莓蛋糕'), ('event','s1','cake','草莓蛋糕')])
    keys = {('event',f'e{i}') for i in range(299)} | {('scene','s1')}
    matches = index.owner_query_matches('吃草莓蛋糕', owner_keys=keys)
    assert [(row['owner_kind'],row['owner_id'],row['entity']) for row in matches] == [('event','e1','草莓蛋糕')]


def test_freshness_parses_each_date_once_and_preserves_evidence(monkeypatch):
    from serein.recall.germany.memory_recall import typed_candidate_shadow as ranking
    original = ranking._memory_time
    calls = []
    def parse(value):
        calls.append(value)
        return original(value)
    monkeypatch.setattr(ranking,'_memory_time',parse)
    rows = [{'owner_id':str(i),'score':.8,'memory_date':date,'passages':[{'text':str(i)}]}
            for i,date in enumerate(('2024-07-15', '2024-05-03', '2024-07-15', 'unknown'))]
    found = ranking.rerank_lane_with_freshness(rows,query='最近一起去看过什么？')
    assert [row['owner_id'] for row in found] == ['0','2','1','3']
    assert len(calls) == 3
    assert all(row['passages'][0]['text'] == row['owner_id'] and row['score'] == .8 for row in found)
    assert all('freshness' not in row for row in rows)
    found[0]['passages'][0]['text'] = 'changed'
    assert rows[0]['passages'][0]['text'] == '0'


def test_explicit_domain_keeps_exact_id_boundaries_and_cue_matching():
    from serein.recall.policy import RecallPolicy
    from serein.recall.query import Query
    from serein.recall.scene import domain_rejection
    doc = {'id':'demo.123', 'kind':'scene', 'title':'草莓蛋糕',
           'metadata':{'domain':'tech', 'scene_cues':['北极星']}}
    policy = RecallPolicy(domains={'tech':'explicit_only'})
    for text in ('上次的草莓蛋糕', '说说北极星', '阅读 demo.123。'):
        assert domain_rejection(doc,Query(text),policy) is None
    for text in ('其他内容', 'demo.1234', 'x:demo.123', 'demox123', 'demo.123-more'):
        assert domain_rejection(doc,Query(text),policy) == 'domain_explicit_only'


def test_native_scoring_matches_complete_recall_and_live_edits(birthday_recall,monkeypatch):
    import json
    import sqlite3
    from contextlib import closing
    from serein.adapters.embedding import EmbeddingClient
    from serein.recall import typed_surface as t
    engine, _, _ = birthday_recall
    original = EmbeddingClient.query
    def query(self, text, **kwargs):
        result = original(self, text, **kwargs)
        result['embedding'] += [0.] * 4094
        return result
    monkeypatch.setattr(EmbeddingClient, 'query', query)
    with closing(sqlite3.connect(engine.settings.index)) as db, db:
        db.execute("UPDATE settings SET value='4096' WHERE key='embedding_dimension'")
        for key, raw in db.execute('SELECT id,embedding FROM vectors').fetchall():
            db.execute('UPDATE vectors SET embedding=?, dimension=4096 WHERE id=?',
                       (json.dumps(json.loads(raw) + [0.] * 4094), key))
    def recall(**kwargs):
        return engine.run('还记得你的生日吗？', method='semantic', min_cosine=.5,
                          user_utterance=True, **kwargs)
    result = recall()
    assert result['selected_refs'] == ['scene:assistant_birthday']
    with monkeypatch.context() as context:
        context.setattr(t, '_np', None)
        scalar = recall()
        for key in ('candidate_scores','cards','selected_refs','context'):
            assert scalar[key] == result[key]
    assert not recall(delivered_ids=['scene:assistant_birthday'])['selected_refs']
    assert not recall(exclude_ids=['assistant_birthday'])['selected_refs']
    assert recall()['selected_refs'] == result['selected_refs']
    with Store(engine.settings.database) as store:
        store.set_lifecycle('assistant_birthday','deleted')
    assert not recall()['selected_refs']
