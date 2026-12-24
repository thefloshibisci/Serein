"""Only the chosen reply belongs in automatic event work. All drafts stay archived."""
import asyncio
import json

from serein.compat.raw_archive import raw_archive
from serein.core.store import Store
from serein.extensions import pipeline as p, pipeline_progress
from test_public_features import settings, ingest, output_for, synthetic_runner


def choose_new(settings):
    raw_archive(settings).ingest([{
        'source_event_id': 'new', 'session_id': 'books', 'role': 'assistant',
        'text': 'Selected answer', 'created_at': '2025-01-01T00:02:00Z',
    }], source='test')
    with Store(settings.database) as store:
        store.conn.execute("INSERT INTO superseded_replies VALUES (2)")


def test_selected_reply_only_in_routing_event_and_progress(settings):
    ingest(settings)
    choose_new(settings)
    prompts = []

    async def run(role, request):
        prompts.append(request['prompt'])
        return output_for(role, request)

    result = asyncio.run(p.advance(settings.database, include_recent=True, runner=run))
    assert result['status'] == 'processed'
    assert 'Selected answer' in ''.join(prompts)
    assert 'Agreed to plan 1' not in ''.join(prompts)
    with Store(settings.database, read_only=True) as store:
        counts = pipeline_progress.counts(store)
        assert counts['archived'] == 3
        assert counts['admitted'] == counts['processed'] == counts['routed'] == 2
        assert counts['pending_unprocessed'] == 0
        assert {r[0] for r in store.conn.execute('SELECT raw_id FROM raw_processing')} == {1, 3}
        assert {r[0] for r in store.conn.execute('SELECT message_id FROM fact_event_sources')} == {'u1', 'new'}
        assert store.conn.execute('SELECT text FROM raw_events WHERE id=2').fetchone()[0] == 'Agreed to plan 1'
    ingest(settings, 2)
    frozen = json.loads(p.new_batch(settings.database, True)['input_json'])
    assert [r['id'] for r in frozen['recent']] == [1, 3]


def test_choose_previous_version_releases_the_first_and_keeps_other_turns(settings):
    ingest(settings)
    choose_new(settings)
    ingest(settings, 2)
    with Store(settings.database) as store:
        store.conn.execute('UPDATE superseded_replies SET raw_id=3')
    p.initialize(settings.database)
    data = json.loads(p.new_batch(settings.database, True)['input_json'])
    assert [r['id'] for r in data['routing_messages']] == [1, 2]
    with Store(settings.database) as store:
        assert [r['id'] for r in p.pending_session_messages(store.conn, 'test', 'books', '')] == [1, 2, 4, 5]


def test_selection_replans_pending_work_without_user_action(settings):
    ingest(settings)
    p.initialize(settings.database)
    initial = p.new_batch(settings.database, True)
    with Store(settings.database) as store:
        store.conn.execute("UPDATE pipeline_batches SET status='waiting_materials' WHERE id=?", (initial['id'],))
        store.conn.execute("""INSERT INTO pipeline_pending_materials
            (batch_id,scope,status,kind,source_ids_json,reason,updated_at)
            VALUES (?,?,'open','unrouted','[1,2]','synthetic','2025-01-01')""", (initial['id'], initial['scope']))
    choose_new(settings)
    assert asyncio.run(p.advance(settings.database, include_recent=True, runner=synthetic_runner))['status'] == 'processed'
    with Store(settings.database) as store:
        assert {r[0] for r in store.conn.execute('SELECT raw_id FROM raw_processing')} == {1, 3}
        assert not store.conn.execute("SELECT 1 FROM pipeline_pending_materials WHERE status IN ('open','running')").fetchone()
        assert store.conn.execute("SELECT status FROM pipeline_batches WHERE id=?", (initial['id'],)).fetchone()[0] == 'superseded_reply'


def test_writer_in_flight_switches_without_publishing_unselected_reply(settings):
    ingest(settings)
    switched = False

    async def run(role, request):
        nonlocal switched
        if role == 'event_writer' and not switched:
            choose_new(settings)
            switched = True
        return output_for(role, request)

    result = asyncio.run(p.advance(settings.database, include_recent=True, runner=run))
    assert switched and result['status'] == 'processed'
    with Store(settings.database) as store:
        assert {r[0] for r in store.conn.execute('SELECT message_id FROM fact_event_sources')} == {'u1', 'new'}
        assert not store.conn.execute('SELECT 1 FROM pipeline_job_failures').fetchone()


def test_older_stores_without_selection_table_still_work(settings):
    ingest(settings)
    with Store(settings.database) as store:
        store.conn.execute("DROP TABLE IF EXISTS superseded_replies")
    assert asyncio.run(p.advance(settings.database, include_recent=True, runner=synthetic_runner))['status'] == 'processed'
    with Store(settings.database, read_only=True) as store:
        assert pipeline_progress.counts(store)['admitted'] == 2


def test_gateway_selection_drives_automatic_event_sources(settings):
    from serein.chat_archive import archive_turn, prepare_turn
    for version in ('discard', 'keep'):
        turn = prepare_turn('books', [{'role': 'user', 'content': 'What is the plan?'}])
        assert archive_turn(settings, turn, {'content': version})['status'] == 'recorded'
    result = asyncio.run(p.advance(settings.database, include_recent=True, runner=synthetic_runner))
    assert result['status'] == 'processed'
    with Store(settings.database, read_only=True) as store:
        assert [r[0] for r in store.conn.execute('SELECT text FROM raw_events ORDER BY id')] == [
            'What is the plan?', 'discard', 'keep']
        assert {r[0] for r in store.conn.execute('SELECT content FROM fact_event_sources')} == {
            'What is the plan?', 'keep'}


def test_daytime_routing_follows_selection_and_refreshes_on_switch_back(settings, monkeypatch):
    from serein.deployment import save_settings
    ingest(settings)
    choose_new(settings)
    for turn in range(2, 6):
        ingest(settings, turn)
    save_settings(settings.database, {'models': [{'id': 'local', 'model': 'synthetic', 'base_url': 'http://127.0.0.1:9/v1'}],
                                     'assignments': {'track_router': 'local'}})
    route = p.route_batch

    async def routed(database, batch, data, runner):
        return await route(database, batch, data, synthetic_runner)

    monkeypatch.setattr(p, 'route_batch', routed)
    for unselected in (2, 3, 2):
        with Store(settings.database) as store:
            store.conn.execute('UPDATE superseded_replies SET raw_id=?', (unselected,))
        asyncio.run(p.flush_routes(settings.database))
        with Store(settings.database) as store:
            assert {r[0] for r in store.conn.execute('SELECT raw_id FROM pipeline_routes')} == set(range(1, 12)) - {unselected}
            assert not p.scope_holds(settings.database)


def test_late_switch_preserves_published_event_but_excludes_it_from_new_context(settings):
    ingest(settings)
    assert asyncio.run(p.advance(settings.database, include_recent=True, runner=synthetic_runner))['status'] == 'processed'
    with Store(settings.database, read_only=True) as store:
        track = store.conn.execute('SELECT track_id FROM pipeline_track_events').fetchone()[0]
    choose_new(settings)
    assert not p.candidates(settings.database, [track])
    new = json.loads(p.new_batch(settings.database, True)['input_json'])
    assert not new['tracks']
    assert 'Agreed to plan 1' not in json.dumps(new)
    with Store(settings.database, read_only=True) as store:
        assert store.conn.execute('SELECT count(*) FROM fact_events').fetchone()[0] == 1
