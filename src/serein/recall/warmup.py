"""Prepare existing vector values in memory before live HTTP accepts requests.

This never prepares an index, generates embeddings or records a recall. Only
vector inputs are reused; visibility is rechecked on each request.
"""

import asyncio
from contextlib import ExitStack
import json
import logging
from pathlib import Path
import sqlite3
import time
from urllib.parse import urlparse

from . import typed_surface
from .index import APPLICATION_ID
from ..configured_models import effective_settings


class _DeadlineReached(Exception):
    pass


def _check_deadline(deadline):
    if time.monotonic() >= deadline:
        raise _DeadlineReached


def _connect(stack, path, deadline):
    _check_deadline(deadline)
    connection = sqlite3.connect(Path(path).resolve().as_uri() + '?mode=ro', uri=True,
                                 timeout=max(.001, min(1.0, deadline - time.monotonic())))
    stack.callback(connection.close)
    connection.row_factory = sqlite3.Row
    connection.set_progress_handler(lambda: int(time.monotonic() >= deadline), 1000)
    return connection


def _batches(identifiers):
    identifiers = tuple(identifiers)
    for offset in range(0, len(identifiers), 400):
        yield identifiers[offset:offset + 400]


def _compatible_profile(selected, profile, dimension):
    """Check existing preparation metadata without constructing any model client.

    This is only a cache compatibility check. It does not claim route readiness;
    requests retain their independent complete route and policy validation.
    """
    if (type(dimension) is not int or dimension < 1 or not isinstance(profile, dict)
            or not isinstance(profile.get('model'), str) or not profile['model']):
        return False
    endpoint = urlparse(selected.embedding.get('endpoint', ''))
    local_http = endpoint.scheme == 'http' and endpoint.hostname in ('localhost', '127.0.0.1', '::1')
    if ((endpoint.scheme != 'https' and not local_http) or endpoint.username or endpoint.password
            or not endpoint.hostname or endpoint.hostname != profile.get('provider_host')):
        return False
    routes = json.loads(Path(selected.recall['routing_file']).read_text(encoding='utf-8'))
    return (isinstance(routes, dict) and routes.get('format') == 'serein-query-routes-v1'
            and routes.get('profile') == profile and routes.get('dimension') == dimension
            and bool(routes.get('generation')) and isinstance(routes.get('policy'), dict)
            and isinstance(routes.get('routes'), list) and bool(routes['routes'])
            and isinstance(routes.get('boundaries'), list))


def _warm_stamps(index, stamps, passages, dimension, deadline):
    # Keep the first complete owners that fit one warm pass. On the next query
    # the same-generation loader reads any remainder and merges it normally.
    capacity = typed_surface._ROW_CACHE_BYTES // (8 * dimension + 512)
    selected = {}
    for batch in _batches(stamps):
        _check_deadline(deadline)
        parts = {}
        if passages:
            markers = ','.join('?' for _ in batch)
            parts = dict(index.execute(
                'SELECT document_id,count(*) FROM passages '
                f'WHERE document_id IN ({markers}) GROUP BY document_id', batch))
        for key in batch:
            size = 1 + parts.get(key, 0)
            if size <= capacity:
                selected[key] = stamps[key]
                capacity -= size
        if not capacity:
            break
    return selected


def _warm_rows(index, stamps, passages, deadline):
    # The reusable row reader owns its own SQLite connection. The startup
    # connection's progress handler cannot interrupt its JSON decoding loop.
    _check_deadline(deadline)
    token = typed_surface._warm_checkpoint.set(lambda: _check_deadline(deadline))
    try:
        return typed_surface._vector_rows(index, stamps, passages)
    finally:
        typed_surface._warm_checkpoint.reset(token)


def _cue_values(cues, owners, model, dimension):
    scenes = (key for key, kind in owners.items() if kind == 'scene')
    for batch in _batches(scenes):
        markers = ','.join('?' for _ in batch)
        yield from cues.execute('SELECT embedding FROM memory_cue_passage_embeddings '
            f'WHERE scene_id IN ({markers}) AND embedding_model=? AND dimension=?',
            (*batch, model, dimension))


def prepare(settings, *, budget_seconds=30.0):
    """One read-only pass with a cooperative time and cache-capacity budget."""
    started = time.monotonic()
    deadline = started + max(0.0, min(30.0, float(budget_seconds)))
    receipt = {'status': 'skipped', 'reason': 'memory_not_prepared',
               'owners': 0, 'vectors': 0, 'invalid_vectors': 0}
    try:
        _check_deadline(deadline)
        selected = effective_settings(settings)
        if not (selected.embedding and selected.reranker and selected.index and selected.index.is_file()
                and selected.recall.get('routing_file')):
            return receipt
        _check_deadline(deadline)
        with ExitStack() as stack:
            canonical = _connect(stack, selected.database, deadline)
            index = _connect(stack, selected.index, deadline)
            if (index.execute('PRAGMA application_id').fetchone()[0] != APPLICATION_ID
                    or index.execute('PRAGMA user_version').fetchone()[0] != 1
                    or not index.execute("SELECT 1 FROM settings WHERE key='build_counts'").fetchone()):
                return receipt
            indexed = {row['id']:row['stamp'] for row in index.execute(
                "SELECT id,stamp FROM documents WHERE kind IN ('event','scene')")}
            # These headers only bound work. Request-time reads still check all
            # source access, freshness, domain rules and live surface settings.
            owners = {row['id']: row['kind'] for row in canonical.execute(
                "SELECT id,kind FROM documents WHERE kind IN ('event','scene') "
                "AND lifecycle='active' AND manual_surface=1") if row['id'] in indexed}
            receipt['owners'] = len(owners)
            profile = json.loads(index.execute(
                "SELECT value FROM settings WHERE key='embedding_profile'").fetchone()[0])
            dimension = json.loads(index.execute(
                "SELECT value FROM settings WHERE key='embedding_dimension'").fetchone()[0])
            if not _compatible_profile(selected, profile, dimension):
                return receipt
            _check_deadline(deadline)
            tables = {row[0] for row in index.execute("SELECT name FROM sqlite_master WHERE type='table'")}
            passages = bool(selected.recall.get('passages_enabled') and 'passages' in tables)
            cue_path = Path(selected.index).parent / 'memory_cue_passage_embeddings.sqlite'
            cues = _connect(stack, cue_path, deadline) if cue_path.is_file() else None
            stamps = {key:indexed[key] for key in owners}
            selected_stamps = _warm_stamps(index, stamps, passages, dimension, deadline)
            complete = len(selected_stamps) == len(stamps)
            for group in _warm_rows(index, selected_stamps, passages, deadline):
                for row in group:
                    receipt['invalid_vectors' if row[-1] is None else 'vectors'] += 1
            if cues is not None:
                for number, row in enumerate(_cue_values(cues, owners, profile['model'], dimension)):
                    _check_deadline(deadline)
                    if number >= typed_surface._VECTOR_CACHE_LIMIT:
                        complete = False
                        break
                    try:
                        typed_surface._decode_vector(row['embedding'])
                    except (TypeError, ValueError, OverflowError):
                        receipt['invalid_vectors'] += 1
                    else:
                        receipt['vectors'] += 1
            _check_deadline(deadline)
            import jieba
            jieba.initialize()
            _check_deadline(deadline)
            if len(owners) >= 100:
                for row in typed_surface._document_payloads(canonical, stamps):
                    _check_deadline(deadline)
                    typed_surface._document_stamp(row['id'], row['kind'], row['revision'],
                        row['title'], row['body_md'], row['metadata_json'])
                # Warm hot evidence pages without retaining any access decision.
                for _ in canonical.execute('SELECT document_id,source_id FROM evidence_bindings WHERE active=1'):
                    _check_deadline(deadline)
                from .policy import RecallPolicy
                from .germany.memory_recall.observed_entities import _term_pattern
                policy_path = RecallPolicy.from_config(selected.recall).germany_policy_file
                if policy_path:
                    profile_file = Path(policy_path)
                    entity_path = json.loads(profile_file.read_text()).get('entity_database')
                    if entity_path and (profile_file.parent / entity_path).is_file():
                        entities = _connect(stack, profile_file.parent / entity_path, deadline)
                        for row in entities.execute('SELECT DISTINCT entity_text FROM observed_entities LIMIT 8192'):
                            _check_deadline(deadline)
                            term = row[0]
                            if term and len(term) <= 128 and not any('一' <= ch <= '鿿' for ch in term):
                                _term_pattern(term)
                _check_deadline(deadline)
            if complete:
                receipt.update(status='warmed', reason='existing_vectors_only')
            else:
                receipt.update(status='partial', reason='vector_cache_capacity')
    except _DeadlineReached:
        receipt.update(status='partial', reason='time_budget')
    except Exception:
        # Paths, model credentials, memory text and raw error messages stay out
        # of both startup logs and the in-memory public diagnostic receipt.
        if time.monotonic() >= deadline:
            receipt.update(status='partial', reason='time_budget')
        else:
            receipt.update(status='skipped', reason='warmup_unavailable')
    finally:
        receipt['elapsed_ms'] = round((time.monotonic() - started) * 1000)
    return receipt


async def startup_prepare(settings):
    # No wait_for: cancellation cannot leave an unobserved worker warming the
    # cache while normal startup proceeds. The finite pass always ends first.
    worker = asyncio.create_task(asyncio.to_thread(prepare, settings))
    try:
        receipt = await asyncio.shield(worker)
    except asyncio.CancelledError:
        await worker
        raise
    logging.getLogger('uvicorn.error.serein_recall_warmup').info('Recall vector warmup status=%s reason=%s vectors=%s elapsed_ms=%s',
        receipt['status'], receipt['reason'], receipt['vectors'], receipt['elapsed_ms'])
    return receipt


def after_update(settings):
    """Warm existing rows only after the queue is drained. No model or recall."""
    try:
        from .vector_epochs import setup
        started = time.monotonic()
        if not setup(settings):
            return
        selected = effective_settings(settings)
        with ExitStack() as stack:
            deadline = started+8
            main = _connect(stack,selected.database,deadline)
            db = _connect(stack,selected.index,deadline)
            owners = {row[0] for row in main.execute(
                "SELECT id FROM documents WHERE kind IN ('scene','event') AND lifecycle='active' AND manual_surface=1")}
            stamps = {row[0]:row[1] for row in db.execute(
                "SELECT id,stamp FROM documents WHERE kind IN ('scene','event')") if row[0] in owners}
            if len(stamps) < 100:
                return
            dimension = json.loads(db.execute(
                "SELECT value FROM settings WHERE key='embedding_dimension'").fetchone()[0])
            passages = bool(selected.recall.get('passages_enabled'))
            stamps = _warm_stamps(db, stamps, passages, dimension, deadline)
            trace = {}
            handle = typed_surface._hook_clock.set(trace)
            try:
                rows = _warm_rows(db, stamps, passages, deadline)
            finally:
                typed_surface._hook_clock.reset(handle)
            logging.getLogger('uvicorn.error.serein_recall').info(
                'vector_refresh=%s owners_read=%d vectors=%d elapsed_ms=%d',
                trace.get('vector_mode','none'),trace.get('owners_read',0),sum(map(len,rows)),
                round((time.monotonic()-started)*1000))
            return trace
    except Exception:
        logging.getLogger(__name__).warning('Vector refresh deferred to next retrieval')
