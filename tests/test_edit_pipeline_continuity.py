"""Everyday prose corrections retain their place in automatic processing."""
import asyncio
import pytest

from test_public_features import settings, ingest, output_for, synthetic_runner
from serein.compat.events import Events
from serein.core.store import Store
from serein.extensions import pipeline as p


def test_corrected_event_remains_visible_to_its_track(settings):
    ingest(settings)
    assert asyncio.run(p.advance(settings.database, include_recent=True,
                                 runner=synthetic_runner))['events'] == 1
    with Store(settings.database, read_only=True) as store:
        old = store.conn.execute("SELECT item_id,updated_at FROM fact_events WHERE status='active'").fetchone()
        track = store.conn.execute('SELECT track_id FROM pipeline_track_events WHERE event_id=?',
                                   (old['item_id'],)).fetchone()[0]
    edited = Events(settings.database).edit(old['item_id'], old['updated_at'],
                                            content='We agreed to meet at the library.')
    candidates = p.candidates(settings.database, [track])
    assert [row['event_id'] for row in candidates] == [edited['event_id']]
    assert candidates[0]['body'] == 'We agreed to meet at the library.'
    assert candidates[0]['source_message_ids'] == [1, 2]
    assert candidates[0]['manual']


@pytest.mark.parametrize('recallable', [True, False, None])
def test_following_activities_append_to_a_correction_without_rewriting_it(settings, recallable):
    ingest(settings)
    asyncio.run(p.advance(settings.database, include_recent=True, runner=synthetic_runner))
    with Store(settings.database, read_only=True) as store:
        old = store.conn.execute("SELECT item_id,updated_at FROM fact_events WHERE status='active'").fetchone()
    events = Events(settings.database)
    events.revise(old['item_id'], recallable=recallable)
    old = events.read(old['item_id'])
    edited = events.edit(old['item_id'], old['updated_at'], content='We agreed to meet at the library.')
    before = events.read(edited['event_id'])
    for number in (2, 3, 4, 5):
        ingest(settings, number)
        result = asyncio.run(p.advance(settings.database, include_recent=True, runner=synthetic_runner))
        assert result['status'] == 'processed' and result['events'] == 1
        assert result['pending'] == 0
    historical = events.read(edited['event_id'])
    assert historical['title'] == before['title'] and historical['body'] == before['body']
    with Store(settings.database, read_only=True) as store:
        active = store.conn.execute("SELECT body FROM fact_events WHERE status='active'").fetchall()
        assert len(active) == 1
        assert active[0]['body'].startswith(before['body'] + '\n\n')
        current = store.conn.execute("SELECT recallable FROM fact_events WHERE status='active'").fetchone()[0]
        assert current == recallable
        assert store.conn.execute('SELECT count(*) FROM raw_processing').fetchone()[0] == 10
        assert store.conn.execute("SELECT count(*) FROM pipeline_pending_materials WHERE status IN ('open','running')").fetchone()[0] == 0


def test_rewrite_after_automatic_append_keeps_the_corrected_version_and_processes_new_sources(settings):
    ingest(settings)
    asyncio.run(p.advance(settings.database, include_recent=True, runner=synthetic_runner))
    with Store(settings.database, read_only=True) as store:
        old = store.conn.execute("SELECT item_id,updated_at FROM fact_events WHERE status='active'").fetchone()
    Events(settings.database).edit(old['item_id'], old['updated_at'], content='We agreed to meet at the library.')
    ingest(settings, 2)
    assert asyncio.run(p.advance(settings.database, include_recent=True, runner=synthetic_runner))['events'] == 1
    with Store(settings.database, read_only=True) as store:
        base = store.conn.execute("SELECT item_id,body FROM fact_events WHERE status='active'").fetchone()
        assert base['body'].startswith('We agreed to meet at the library.\n\n')

    async def request_rewrite(role, request):
        output = output_for(role, request)
        if role == 'event_curator':
            assert output['events'][0]['base_event_ids'] == [base['item_id']]
            output['events'][0]['action'] = 'rewrite'
        return output

    ingest(settings, 3)
    result = asyncio.run(p.advance(settings.database, include_recent=True, runner=request_rewrite))
    assert result['status'] == 'processed' and result['events'] == 1 and not result['pending'], result
    with Store(settings.database, read_only=True) as store:
        active = dict(store.conn.execute("SELECT item_id,body FROM fact_events WHERE status='active'"))
        assert active.pop(base['item_id']) == base['body']
        assert len(active) == 1
        assert {row[0] for row in store.conn.execute(
            "SELECT message_id FROM fact_event_sources WHERE item_id=?", (next(iter(active)),))} == {'u3', 'a3'}
        assert store.conn.execute('SELECT count(*) FROM raw_processing').fetchone()[0] == 6


def test_startup_reconnects_corrections_saved_by_an_older_version(settings):
    ingest(settings)
    asyncio.run(p.advance(settings.database, include_recent=True, runner=synthetic_runner))
    with Store(settings.database, read_only=True) as store:
        old = store.conn.execute("SELECT item_id,updated_at FROM fact_events WHERE status='active'").fetchone()
        track = store.conn.execute('SELECT track_id FROM pipeline_track_events WHERE event_id=?',
                                   (old['item_id'],)).fetchone()[0]
    edited = Events(settings.database).edit(old['item_id'], old['updated_at'], content='The corrected appointment.')
    with Store(settings.database) as store:
        store.conn.execute('DELETE FROM pipeline_track_events WHERE event_id=?', (edited['event_id'],))
        store.conn.execute('DELETE FROM pipeline_event_details WHERE event_id=?', (edited['event_id'],))
        store.conn.execute("DELETE FROM background_state WHERE name='pipeline_corrections_v1'")
    p.initialize(settings.database)
    candidates = p.candidates(settings.database, [track])
    assert [row['event_id'] for row in candidates] == [edited['event_id']]
    assert candidates[0]['corrected']
