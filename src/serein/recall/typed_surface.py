"""Mixed Scene/Event recall, with Germany's gates and evidence formatting.

The upstream candidate and admission functions are read-only. This adapter owns
storage translation; model configuration and actual delivery remain with callers.
"""

from array import array
from collections import Counter, OrderedDict
from contextlib import closing
from copy import copy
from functools import lru_cache
import json
import math
import hashlib
import os
import sqlite3
from sys import getsizeof
from contextvars import ContextVar

_hook_clock = ContextVar('hook_clock', default=None)
_warm_checkpoint = ContextVar('warm_checkpoint', default=None)


def mark(stage):
    trace = _hook_clock.get()
    if trace is not None:
        tick = time.monotonic()
        trace['ms'][stage] = round(1000*(tick-trace['last']))
        trace['last'] = tick

from operator import mul
import re
from threading import Lock
import time
from pathlib import Path
from types import SimpleNamespace

from . import scene
from .germany.candidates import CandidateGateway
from .germany.memory_recall.typed_admission_shadow import evaluate_typed_admission_shadow
from .germany.memory_recall.typed_candidate_shadow import rerank_lane_with_freshness
from .index import Search, content_stamp, unit_vector
from .rendering import render
from .person_references import resolve_person_references
from .reranker_input import memory_document
from .legacy_indexes import retrieval_indexes
from .germany.memory_recall.fact_event_lexical_shadow import _source_hash as lexical_hash
from ..deployment import read_from_store


_VECTOR_CACHE_LIMIT = 4096
_VECTOR_CACHE: OrderedDict[bytes, array] = OrderedDict()
_VECTOR_CACHE_LOCK = Lock()

try:
    import orjson as _vector_json
except ImportError:
    _vector_json = None


try:
    import numpy as _np
except ImportError:
    _np = None


@lru_cache(maxsize=4096)
def _document_view(identifier, kind, revision, title, body_md, metadata_json):
    """Reuse pure projections only. Access, lifecycle and scope stay request-local."""
    metadata = json.loads(metadata_json)
    doc = dict(id=identifier, kind=kind, revision=revision, title=title,
               body_md=body_md, metadata=metadata)
    body = scene.evidence_text(doc) if kind == 'scene' else body_md
    lexical = (lexical_hash({**metadata, 'item_id': identifier, 'item_type': 'event',
                             'title': title, 'body': body_md}) if kind == 'event' else None)
    return content_stamp(doc), metadata, body, lexical


def _document_payloads(conn, identifiers):
    """Do not materialize current bodies for inactive or unselected owners."""
    identifiers = tuple(identifiers)
    for start in range(0, len(identifiers), 400):
        batch = identifiers[start:start + 400]
        yield from conn.execute(
            "SELECT d.*,r.number AS body_revision,r.title,r.body_md,r.body_sha256,r.metadata_json "
            "FROM documents d JOIN revisions r ON r.document_id=d.id AND r.number=d.revision "
            "WHERE d.id IN ({})".format(','.join('?' for _ in batch)), batch)


def _decode_vector(raw):
    """Decode a stored JSON vector once, keyed by its exact serialized value."""
    text = str(raw)
    key = hashlib.sha256(text.encode('utf-8','surrogatepass')).digest()
    with _VECTOR_CACHE_LOCK:
        cached = _VECTOR_CACHE.get(key)
        if cached is not None:
            _VECTOR_CACHE.move_to_end(key)
            return cached
    # HTTP/embedding installs use the fast parser only for vector payloads.
    # CLI-only installs and legacy inputs unsupported by it retain stdlib
    # parsing, including its validation and exception types.
    if _vector_json is None:
        values = json.loads(text)
    else:
        try:
            values = _vector_json.loads(text)
        except _vector_json.JSONDecodeError:
            values = json.loads(text)
    # JSON produces only builtin types. The array conversion rejects strings,
    # nulls and containers in C; reject JSON booleans explicitly because their
    # numeric conversion would otherwise accept them as 0/1. Numeric JSON text
    # cannot contain either literal, so this also safely covers nested values.
    if not isinstance(values, list) or 'true' in text or 'false' in text:
        raise ValueError('Stored embedding is not a finite JSON number array')
    try:
        decoded = array('d', values)
    except TypeError:
        raise ValueError('Stored embedding is not a finite JSON number array') from None
    if not all(map(math.isfinite, decoded)):
        raise ValueError('Stored embedding is not a finite JSON number array')
    with _VECTOR_CACHE_LOCK:
        existing = _VECTOR_CACHE.get(key)
        if existing is not None:
            _VECTOR_CACHE.move_to_end(key)
            return existing
        _VECTOR_CACHE[key] = decoded
        _VECTOR_CACHE.move_to_end(key)
        while len(_VECTOR_CACHE) > _VECTOR_CACHE_LIMIT:
            _VECTOR_CACHE.popitem(last=False)
    return decoded


def _dot(left, right):
    # Keep the same ordered Python float products and builtin sum arithmetic.
    # map avoids a Python generator frame for each coordinate; unlike sumprod,
    # it does not introduce a higher-precision accumulation or alter rounding.
    return sum(map(mul, left, right))


def _cosine(left, right):
    if len(left) != len(right) or not left:
        return None
    right_norm = math.sqrt(sum(value * value for value in right))
    if not right_norm:
        return None
    return _dot(left, right) / right_norm


def _rows_for_ids(conn, statement, identifiers):
    """Read vector payloads only for this query's current eligible owners."""
    identifiers = tuple(identifiers)
    for start in range(0, len(identifiers), 400):
        batch = identifiers[start:start + 400]
        yield from conn.execute(statement.format(','.join('?' for _ in batch)), batch)


# Cache only the vector rows for a matching index generation. Never reuse
# canonical visibility decisions, query, ranking or final response.
_ROW_LOCK = Lock()
_ROW_STATE = {}
# 4,795 vectors at 4,096 doubles each need 150 MiB before passage metadata.
# Rows reference the decoder's arrays directly. Allow growth without making
# every read reload the owners past the old 96 MiB cutoff.
_ROW_CACHE_BYTES = 192 * 1024 * 1024


def _cache_payload(rows, stamps):
    """Retain complete owners. Oversized owners are still scored on every query."""
    sizes = dict.fromkeys(stamps, 0)
    for group in rows:
        for row in group:
            sizes[row[0]] += getsizeof(row) + getsizeof(row[-1])
    for owner, part, _ in rows[1]:
        sizes[owner] += getsizeof(part) + getsizeof(part['text'])
    if sum(sizes.values()) <= _ROW_CACHE_BYTES:
        return rows, dict(stamps)
    remaining = _ROW_CACHE_BYTES
    kept = {}
    for owner, size in sizes.items():
        if size <= remaining:
            kept[owner] = stamps[owner]
            remaining -= size
    return tuple([row for row in group if row[0] in kept] for group in rows), kept


def clear_vector_rows():
    with _ROW_LOCK:
        if "db" in _ROW_STATE:
            _ROW_STATE["db"].close()
        _ROW_STATE.clear()


def _read_vectors(conn, stamps, passages):
    checkpoint = _warm_checkpoint.get()
    def decode(row):
        if checkpoint is not None:
            checkpoint()
        try:
            return _decode_vector(row['embedding'])
        except (TypeError, ValueError):
            return None
    whole = [(r['id'], decode(r)) for r in _rows_for_ids(conn,
             'SELECT id,embedding FROM vectors WHERE id IN ({})', stamps)]
    parts = []
    if passages:
        for r in _rows_for_ids(conn,
                'SELECT * FROM passages WHERE document_id IN ({}) AND embedding IS NOT NULL', stamps):
            if stamps.get(r['document_id']) == r['stamp']:
                parts.append((r['document_id'], {k:r[k] for k in
                    ('ordinal','start_offset','end_offset','text')}, decode(r)))
    whole.sort(key=lambda row:row[0])
    parts.sort(key=lambda row:(row[0],row[1]['ordinal']))
    return whole, parts


def _record_cache(mode, owners):
    trace = _hook_clock.get()
    if trace is not None:
        trace['vector_mode'] = mode
        trace['owners_read'] = owners


def _merge_rows(old, fresh, unchanged):
    whole, parts = ([row for row in group if row[0] in unchanged]+added
                    for group,added in zip(old, fresh))
    whole.sort(key=lambda row:row[0])
    parts.sort(key=lambda row:(row[0],row[1]['ordinal']))
    return whole,parts


def _load_generation(db, state, stamps, passages, generation):
    from .vector_epochs import snapshot
    reusable = set()
    if state.get('key') == generation and db.execute('PRAGMA data_version').fetchone()[0] == generation[0]:
        # Same pinned generation, including legacy indexes without edit markers.
        reusable = {owner for owner,stamp in stamps.items() if state['stamps'].get(owner) == stamp}
        contract,tags = state['contract'],state['tags']
    else:
        contract, tags = snapshot(db)
        if (contract is not None and state.get('contract') == contract
                and state.get('passages') == passages):
            for key,stamp in stamps.items():
                tag = tags.get(key)
                if (tag is not None and tag[0] == stamp and tag == state['tags'].get(key)
                        and state['stamps'].get(key) == stamp):
                    reusable.add(key)
    needed = {key:stamp for key,stamp in stamps.items() if key not in reusable}
    fresh = _read_vectors(db, needed, passages) if needed else ([],[])
    rows = _merge_rows(state['rows'],fresh,reusable) if reusable else fresh
    mode = 'incremental' if reusable else 'full'
    return rows,contract,tags,mode,len(needed)


def borrowed_vector_rows(conn, stamps, passages):
    """Borrow current rows for a separate scan without replacing the live cache."""
    empty = {}, [], []
    # Concurrent borrowers share only the generation check. Allow brief
    # contention without making them wait through a cold index load.
    if conn.in_transaction or not _ROW_LOCK.acquire(timeout=.08):
        return empty
    try:
        state = _ROW_STATE
        if 'key' not in state or (passages and not state['passages']):
            return empty
        path = conn.execute('PRAGMA database_list').fetchone()[2]
        if not path:
            return empty
        stat = os.stat(path)
        if state['identity'] != (os.getpid(), path, stat.st_dev, stat.st_ino):
            return empty
        version = state['db'].execute('PRAGMA data_version').fetchone()[0]
        if state['key'] != (version, stat.st_mtime_ns, stat.st_ctime_ns, state['passages'], stat.st_size):
            return empty
        available = state['stamps']
        whole, parts = state['rows']
    except (OSError, sqlite3.OperationalError):
        # A concurrent swap or exclusive writer leaves the caller's scan intact.
        return empty
    finally:
        _ROW_LOCK.release()
    warm = {owner: stamp for owner, stamp in stamps.items() if available.get(owner) == stamp}
    return (warm, [r for r in whole if r[0] in warm],
            [r for r in parts if r[0] in warm] if passages else [])


def _vector_rows(conn, stamps, passages):
    path = conn.execute('PRAGMA database_list').fetchone()[2]
    if not path or conn.in_transaction or len(stamps) < 100:
        _record_cache('direct',len(stamps))
        return _read_vectors(conn, stamps, passages)
    with _ROW_LOCK:
        stat = os.stat(path)
        identity = (os.getpid(), path, stat.st_dev, stat.st_ino)
        state = _ROW_STATE
        if state.get('identity') != identity:
            if 'db' in state:
                state['db'].close()
            state.clear()
            db = sqlite3.connect(Path(path).as_uri()+'?mode=ro', uri=True, check_same_thread=False)
            db.row_factory = sqlite3.Row
            state.update(identity=identity, db=db)
        db = state['db']
        version = db.execute('PRAGMA data_version').fetchone()[0]
        key = (version, stat.st_mtime_ns, stat.st_ctime_ns, passages, stat.st_size)
        if state.get('key') == key and stamps.items() <= state['stamps'].items():
            _record_cache('hit',0)
            if state['stamps'] == stamps:
                return state['rows']
            # A prewarmed superset must never widen live eligibility.
            return tuple([r for r in group if r[0] in stamps] for group in state['rows'])
        db.execute('BEGIN')
        try:
            rows,contract,tags,mode,count = _load_generation(db,state,stamps,passages,key)
        finally:
            db.rollback()
        after = os.stat(path)
        if (after.st_dev,after.st_ino) != (stat.st_dev,stat.st_ino):
            # As with explicitly pinned readers, use only the caller's index.
            _record_cache('swap',len(stamps))
            return _read_vectors(conn,stamps,passages)
        if (version == db.execute('PRAGMA data_version').fetchone()[0] and
                (after.st_mtime_ns,after.st_ctime_ns,after.st_size) == key[1:3]+key[4:]):
            retained, eligible = _cache_payload(rows, stamps)
            state.update(key=key,rows=retained,stamps=eligible,passages=passages,
                         contract=contract,tags=tags)
        else:
            mode='uncached'
        _record_cache(mode,count)
        return rows


def _score(query, stored):
    if not hasattr(math, 'sumprod'):
        return round(_dot(query, stored), 4)
    try:
        value = math.sumprod(query, stored)
        # Reuse original arithmetic near rounding boundaries or for unusual data.
        if abs(value) <= 1.001 and abs(value*10000 - round(value*10000)) < .49999:
            return round(value, 4)
    except (OverflowError, ValueError):
        pass
    return round(_dot(query, stored), 4)


def _scorer(vector):
    """One native query array. Index arrays are borrowed, never stacked or copied."""
    if _np is None or len(vector) < 128:
        return lambda stored: _score(vector, stored)
    query = _np.asarray(vector, dtype=_np.float64)

    def score(stored):
        values = _np.frombuffer(stored, dtype=_np.float64)
        value = float(query.dot(values))
        # Same four-decimal decision as the scalar path, including ties.
        if abs(value) <= 1.001 and abs(value*10000 - round(value*10000)) < .49999:
            return round(value, 4)
        return _score(vector, stored)

    return score


class Snapshot:
    def __init__(self, search, query, policy, embedding, cutoff, use_passages, settings):
        self.search, self.query = search, query
        self.objects, self.catalog, self.whole, self.passages = {}, {}, {}, {}
        self.suppressed = Counter()
        stored = search.conn.execute("SELECT value FROM settings WHERE key='embedding_profile'").fetchone()
        if stored is None or json.loads(stored[0]) != embedding['profile'] or embedding['query'] != query.text:
            raise ValueError('Query embedding must match the indexed profile and original query')
        dimension = json.loads(search.conn.execute("SELECT value FROM settings WHERE key='embedding_dimension'").fetchone()[0])
        vector = unit_vector(embedding['embedding'], dimension) if dimension is not None else []
        self.query_vector = vector
        self.cutoff = cutoff
        self.lexical, self.cues = retrieval_indexes(settings, embedding['profile'])
        indexed = {row['id']: dict(row) for row in search.conn.execute(
            "SELECT * FROM documents WHERE kind IN ('scene','event')")}
        canonical = search.reader.store.conn
        current_rows = canonical.execute(
            "SELECT d.* "
            "FROM documents d JOIN revisions r ON r.document_id=d.id AND r.number=d.revision "
            "WHERE d.kind IN ('scene','event')").fetchall()
        # Coverage depends on every active Scene, including quiet and unindexed
        # Scenes. Its skinny headers must therefore remain in this inventory.
        documents = {row['id']: dict(row) for row in current_rows}
        payload_ids = [key for key, doc in documents.items()
                       if key in indexed and doc['lifecycle'] == 'active' and doc['manual_surface'] == 1]
        projections = {}
        for row in _document_payloads(canonical, payload_ids):
            doc = dict(row)
            view = _document_view(doc['id'], doc['kind'], doc['revision'], doc['title'],
                                  doc['body_md'], doc.pop('metadata_json'))
            projections[doc['id']] = view
            doc['metadata'] = view[1]
            documents[doc['id']] = doc
        mark('documents')
        source_sets = {}
        for row in canonical.execute("SELECT document_id,source_id FROM evidence_bindings WHERE active=1"):
            source_sets.setdefault(row['document_id'], set()).add(row['source_id'])
        mark('bindings')
        predecessors = {row[0] for row in canonical.execute("SELECT predecessor_id FROM event_replacements")}
        source_scenes = {}
        for document_id, sources in source_sets.items():
            doc = documents.get(document_id)
            if not doc or doc['kind'] != 'scene' or doc['lifecycle'] != 'active':
                continue
            for source_id in sources:
                source_scenes.setdefault(source_id, set()).add(document_id)
        covered = set()
        for document_id, doc in documents.items():
            sources = source_sets.get(document_id, set())
            if doc['kind'] != 'event' or not sources:
                continue
            possible = None
            for source_id in sources:
                possible = set(source_scenes.get(source_id, set())) if possible is None else possible & source_scenes.get(source_id, set())
                if not possible:
                    break
            if possible:
                covered.add(document_id)
        stamps = {}
        for document_id, indexed_row in indexed.items():
            doc = documents.get(document_id)
            if not doc:
                self.suppressed['missing_or_deleted'] += 1
                continue
            if doc['lifecycle'] != 'active':
                self.suppressed['lifecycle_not_active'] += 1
                continue
            if doc['manual_surface'] != 1:
                self.suppressed['manual_surface_not_enabled'] += 1
                continue
            if document_id not in projections:
                self.suppressed['missing_or_deleted'] += 1
                continue
            if doc['metadata'].get('memory_role') == 'feel':
                from ..core.feelings import surface_reasons
                if surface_reasons(search.reader.store, doc):
                    self.suppressed['feel_surface_policy'] += 1
                    continue
            if doc['kind'] == 'event' and doc['id'] in predecessors:
                self.suppressed['replaced_by_event'] += 1
                continue
            if doc['kind'] == 'event' and doc['id'] in covered:
                self.suppressed['covered_by_scene'] += 1
                continue
            if doc['id'] in query.exclude_ids or doc['kind'] + ':' + doc['id'] in query.exclude_ids:
                self.suppressed['excluded_by_request'] += 1
                continue
            if scene.domain_rejection(doc, query, policy):
                self.suppressed[doc['kind'] + '_domain_rejected'] += 1
                continue
            if projections[document_id][0] != indexed_row['stamp']:
                self.suppressed['stale_content_rebuild_required'] += 1
                continue
            obj = {'kind': doc['kind'], 'id': doc['id'], 'status': doc['lifecycle'], 'readable': True,
                   'document': doc, 'evidence': [], 'comments': [],
                   'surface_state': {'document_id': doc['id'], 'can_surface': True, 'reasons': [], 'covering_scene_ids': []}}
            self.objects[doc['id']] = obj
            stamps[doc['id']] = indexed_row['stamp']
            body = projections[document_id][2]
            meta=doc['metadata']
            day=(meta.get('local_date') or meta.get('source_started_at') or '') if doc['kind']=='event' else (
                meta.get('date') or meta.get('created') or doc['created_at'] or meta.get('updated_at') or '')
            self.catalog[doc['id']] = {'owner_kind': doc['kind'], 'title': doc['title'], 'body': body,
                'memory_date': str(day), 'recallable': obj['surface_state']['can_surface']}
        whole, parts = _vector_rows(search.conn, stamps, bool(use_passages and search.has_passages))
        mark('vector_load')
        score_vector = _scorer(vector)
        for key, stored_vector in whole:
            if stored_vector is None:
                self.suppressed['invalid_whole_vector'] += 1
            elif len(stored_vector) == len(vector):
                self.whole[key] = score_vector(stored_vector)
        for key, part, stored_vector in parts:
            if stored_vector is None:
                self.suppressed['invalid_passage_vector'] += 1
            elif len(stored_vector) == len(vector):
                self.passages.setdefault(key, []).append({**part, 'score': score_vector(stored_vector)})
        for rows in self.passages.values():
            rows.sort(key=lambda row:(-row['score'],row['ordinal']))
        mark('vector_scoring')
        self.cue_allowed=set()
        if Path(self.cues.db_path).is_file():
            with closing(self.cues._connect()) as db:
                states={r['scene_id']:r['source_hash'] for r in db.execute('SELECT scene_id,source_hash FROM memory_cue_passage_scene_state')}
            owners=[{'id':key,'title':obj['document']['title'],'cues':obj['document']['metadata'].get('scene_cues')}
                    for key,obj in self.objects.items() if obj['document']['kind']=='scene']
            parts={('scene',key):sorted(rows,key=lambda r:r['ordinal']) for key,rows in self.passages.items()}
            self.cue_allowed={row['scene_id'] for row in self.cues._normalize_scenes(owners,parts)
                              if states.get(row['scene_id'])==self.cues._source_hash(**row)}
        self.lexical_allowed=set()
        if Path(self.lexical.db_path).is_file():
            with closing(self.lexical._connect()) as db:
                states={r['item_id']:r['source_hash'] for r in db.execute('SELECT item_id,source_hash FROM lexical_documents')}
            for key,obj in self.objects.items():
                doc=obj['document']
                if doc['kind']=='event' and states.get(key)==projections[key][3]:
                    self.lexical_allowed.add(key)

    def whole_search(self, kind, allowed, limit):
        rows = [{'owner_id':key, 'score':score} for key,score in self.whole.items()
                if self.catalog[key]['owner_kind']==kind and (allowed is None or key in allowed)
                and score >= self.cutoff]
        return sorted(rows,key=lambda row:(-row['score'],row['owner_id']))[:limit]

    def search_scene_whole_by_embedding(self, vector, *, scene_ids, top_k):
        return [{'scene_id':row['owner_id'],'score':row['score']} for row in self.whole_search('scene',scene_ids,top_k)]

    def search_by_embedding(self, vector, *, top_k, owner_kinds=None, passages_per_owner=2,
                            allowed_owner_ids=None, memory_kinds=None, allowed_memory_ids=None,
                            allowed_scene_ids=None):
        if memory_kinds is not None:
            return {'matches':[{'memory_id':row['owner_id'],'memory_kind':'event','score':row['score']}
                               for row in self.whole_search('event',allowed_memory_ids,top_k)]}
        if owner_kinds is None:
            allowed=self.cue_allowed if allowed_scene_ids is None else self.cue_allowed&allowed_scene_ids
            if not self.query_vector or not Path(self.cues.db_path).is_file():
                return {'status':'unavailable','reason':'index_missing_or_query_empty','matches':[]}
            model=str(getattr(self.cues.embedding_engine,'model','') or '')
            with closing(self.cues._connect()) as db:
                cue_rows=db.execute('SELECT * FROM memory_cue_passage_embeddings').fetchall()
            best={}
            for row in cue_rows:
                scene_id=str(row['scene_id'])
                if scene_id not in allowed or str(row['embedding_model']) != model or int(row['dimension']) != len(self.query_vector):
                    continue
                try:
                    score=_cosine(self.query_vector,_decode_vector(row['embedding']))
                except (TypeError,ValueError,json.JSONDecodeError):
                    self.suppressed['invalid_cue_vector'] += 1
                    continue
                if score is None: continue
                passage={'ordinal':int(row['passage_ordinal']),'start_offset':int(row['evidence_start_offset']),
                    'end_offset':int(row['evidence_end_offset']),'text':str(row['evidence_text']),
                    'evidence_start_offset':int(row['evidence_start_offset']),'evidence_end_offset':int(row['evidence_end_offset']),
                    'evidence_text':str(row['evidence_text']),'context_start_offset':int(row['passage_start_offset']),
                    'context_end_offset':int(row['passage_end_offset']),'context_text':str(row['passage_text']),
                    'score':round(score,4)}
                candidate={'owner_kind':'scene','owner_id':scene_id,'score':round(score,4),
                    'matched_cues':[str(row['cue'])],'binding_confidence':round(float(row['confidence']),4),
                    'passages':[passage],'candidate_only':True,'decision_applied':False}
                if scene_id not in best or score > best[scene_id]['score']:
                    best[scene_id]=candidate
            matches=sorted(best.values(),key=lambda row:(-row['score'],row['owner_id']))[:top_k]
            return {'status':'ok','candidate_count':len(best),'matches':matches,
                    'candidate_only':True,'decision_applied':False}
        rows = [{'owner_kind':self.catalog[key]['owner_kind'],'owner_id':key,'score':parts[0]['score'],
                 'passages':parts[:passages_per_owner]} for key,parts in self.passages.items()
                if self.catalog[key]['owner_kind'] in owner_kinds and parts[0]['score'] >= self.cutoff
                and (allowed_owner_ids is None or (self.catalog[key]['owner_kind'],key) in allowed_owner_ids)]
        return {'matches':sorted(rows,key=lambda row:(-row['score'],row['owner_kind'],row['owner_id']))[:top_k]}

    def search_lexical(self, text, *, top_k, memory_kinds, allowed_memory_ids=None):
        allowed=self.lexical_allowed if allowed_memory_ids is None else self.lexical_allowed&set(allowed_memory_ids)
        return self.lexical.search(text,top_k=top_k,memory_kinds=memory_kinds,allowed_memory_ids=allowed)


def scope_members(reader):
    """Read active Arc membership in batches without materializing every object."""
    conn=reader.store.conn
    narratives={}
    for row in conn.execute(
        "SELECT d.id,d.revision,r.metadata_json FROM documents d JOIN revisions r "
        "ON r.document_id=d.id AND r.number=d.revision "
        "WHERE d.kind='narrative' AND d.lifecycle='active'"):
        meta=json.loads(row['metadata_json'])
        arc_key=str((meta.get('legacy_registry') or meta).get('arc_key') or '')
        if arc_key:
            narratives[row['id']]={'arc_key':arc_key,'revision':row['revision']}
    members={row['arc_key']:set() for row in narratives.values()}
    dispositions={}
    for row in conn.execute(
        "SELECT document_id,revision,kind,target_id,disposition FROM narrative_materials "
        "WHERE kind IN ('event','scene')"):
        owner=narratives.get(row['document_id'])
        if not owner or row['revision'] != owner['revision']:
            continue
        key=(row['document_id'],row['kind'],row['target_id'])
        dispositions.setdefault(key,set()).add(row['disposition'])
    narratives_by_arc={}
    for document_id, owner in narratives.items():
        narratives_by_arc.setdefault(owner['arc_key'], []).append(document_id)
    for row in conn.execute("SELECT arc_key,event_id FROM event_arc_links"):
        for document_id in narratives_by_arc.get(row['arc_key'], []):
            key=(document_id,'event',row['event_id'])
            dispositions.setdefault(key,set()).add('appended')
    active={(row['kind'],row['id']) for row in conn.execute(
        "SELECT kind,id FROM documents WHERE kind IN ('event','scene') AND lifecycle!='deleted'")}
    for (document_id,kind,target_id),values in dispositions.items():
        if 'excluded' not in values and values.intersection({'linked','appended'}) and (kind,target_id) in active:
            members[narratives[document_id]['arc_key']].add((kind,target_id))
    return members


def mixed_candidates(snapshot, found, members, query):
    """Rank every eligible mixed vector; candidate admission is applied later."""
    scope_key=(found.get('entity_scope',{}).get('scope_anchor') or {}).get('arc_key')
    allowed=members.get(scope_key,set()) if scope_key else None
    rows=[]
    for key,doc in snapshot.catalog.items():
        owner=(doc['owner_kind'],key)
        if not doc['recallable'] or (allowed is not None and owner not in allowed):continue
        whole=snapshot.whole.get(key)
        parts=snapshot.passages.get(key,[])
        passage=parts[0]['score'] if parts else None
        scores=[score for score in (whole,passage) if score is not None]
        if not scores or max(scores)<snapshot.cutoff:continue
        score=max(scores)
        evidence=parts[:2] if passage is not None and (whole is None or passage>=whole) else [{
            'ordinal':0,'start_offset':0,'end_offset':len(doc['body']),'text':doc['body'],'score':whole}]
        components={k:v for k,v in (('whole',whole),('passage',passage)) if v is not None}
        sources=[]
        if whole is not None:sources.append(f'{owner[0]}_whole_embedding')
        if passage is not None:sources.append(f'{owner[0]}_passage_embedding')
        rows.append({'owner_kind':owner[0],'owner_id':key,'title':doc['title'],
                     'memory_date':doc['memory_date'],'score':score,'passages':evidence,
                     'score_components':components,'candidate_sources':sources,
                     'signal_scores':{f'{name}_cosine':value for name,value in components.items()}})
    return rerank_lane_with_freshness(rows,query=query.text,copy_rows=False)


_RECALL_INTENT = re.compile(r'还记得|记得|想起|回忆|上次(?:聊|说|看|读|做)')


def _channel_rows(found, lane, channel):
    return list((((found.get('lanes') or {}).get(lane) or {}).get(channel) or {}).get('matches') or [])


def _entity_matches(index, query, owner_keys):
    if index is None or not hasattr(index,'owner_query_matches'):
        return []
    output=[]
    keys=sorted(owner_keys)
    for offset in range(0,len(keys),300):
        output.extend(index.owner_query_matches(query,owner_keys=set(keys[offset:offset+300]),limit=100))
    return output


# Score only text from the current eligible catalog, never the source archive or
# a previous snapshot. These weights affect entry, not admission or vector scores.
_WEAK_ANCHORS = frozenset('我们 咱俩 咱们 你们 他们 那天 以前 那个 这个 什么 怎么 谁的 那次 哪些 哪个 上次 这次 那本 一般 喜欢 记得 回忆 之前 自己 现在 一起 还行 知道 时候 宝宝 老公 老婆 还是 当时 几分 多少 有没有 可以 还有 你说 我说 刚才 刚刚 后来 之前'.split())
_QUANTITY = re.compile(r'(?:几|多少|哪)[个只杯份]?(分钟|小时|[分岁折元块天月年斤克米])([\u4e00-\u9fff]?)')
_NUMBER = r'[一二三四五六七八九十百千万两零半全\d]+'


def _anchor_candidates(snapshot, ranked, text, hints=()):
    if not snapshot or not ranked or len(text)>384:
        return []
    from .germany.memory_recall.fact_event_lexical_shadow import lexical_terms
    terms = list(dict.fromkeys(t for t in lexical_terms(text)
        if 2 <= len(t) <= 24 and t not in _WEAK_ANCHORS and re.search('[\u4e00-\u9fff]', t)))[:10]
    terms.extend(t for t in hints if t not in terms and t not in _WEAK_ANCHORS)
    if re.search(r'写|创作|连载|笔下', text) and re.search(r'小说|同人|作品|文章|故事', text):
        terms.extend(t for t in ('同人文','短篇','小说','连载','作品') if t not in terms)
        authored=True
    else:
        authored=False
    if not terms:
        return []
    n=len(ranked)
    fields=[]; frequency=Counter()
    for rank,row in enumerate(ranked):
        doc=snapshot.catalog[row['owner_id']]
        content=doc['title']+'\n'+doc['body']
        matches=[t for t in terms if t in content]
        if matches:
            fields.append((rank,row,matches,content));frequency.update(matches)
    weights={t:math.log((n+1)/(count+1)) for t,count in frequency.items()
             if count<=max(3,n*(.05 if len(t)==2 else .12)) and count<n}
    quantity=_QUANTITY.search(text)
    number=re.compile(_NUMBER+quantity[1]) if quantity else None
    ranked_terms=[]
    for rank,row,matches,content in fields:
        specific=[t for t in matches if t in weights]
        if not specific:continue
        # Prefer distinct terms appearing near one another over unrelated mentions.
        score=sum(weights[t] for t in specific)
        if len(specific)>1:
            starts=[content.index(t) for t in specific]
            if max(starts)-min(starts)<80:score+=1.5
        if authored and re.search(r'(?:写的|写过|创作|笔下|连载|执笔|写完).{0,16}?(?:文|作品|短篇|小说|故事)《',content):
            score+=10
        if number:
            for t in specific:
                pos=content.index(t);near=content[max(0,pos-40):pos+len(t)+40]
                if number.search(near) and (not quantity[2] or quantity[2] in near):
                    score+=3+min(3,len(set(number.findall(near))));break
        ranked_terms.append((-score,rank,row,specific))
    ranked_terms.sort(key=lambda x:x[:2])
    return [(row,terms) for _,_,row,terms in ranked_terms[:3]]


def _literal_mismatch(query, document):
    """Filter obvious analogies for literal quantity questions and priced services."""
    if re.search(r'比喻|打比方|形容|玩笑|假如|如果|好比|好像|自动续订我',query):return False
    body=document['body']
    price=re.search(r'\d+(?:\.\d+)?\s*(?:美?元|块|刀|美元|欧元|英镑)|[$¥￥]\d+',query)
    if price and re.search('订阅|续费|扣费|续订',query):
        if re.search(r'(?:订阅|续订)(?:人类|一个人)|(?:假如|比作|打比方).{0,10}订阅',body) and not re.search(r'\d+\s*(?:元|块|刀|美元)|[$¥￥]\d+',body):
            return True
    quantity=_QUANTITY.search(query)
    if not quantity:return False
    number=re.compile(_NUMBER+quantity[1])
    matches=list(number.finditer(body))
    if not matches:return False
    return all(re.search(r'(?:好比|比作|就像|如同|打比方|比喻)[^，。；！？,\n]{0,10}$',body[max(0,m.start()-16):m.start()]) or
               (re.search(r'(?:跟|和|像)[^，。；！？,\n]{1,8}$',body[max(0,m.start()-12):m.start()]) and
                re.match(r'[^，。；！？,\n]{0,5}(?:差不多|一样|似的)',body[m.end():m.end()+10])) for m in matches)


def select_candidate_pool(snapshot, found, ranked, entity_matches, query, *, limit=20,
                          body_threshold=.50, cue_threshold=.55, topic_hints=()):
    """Keep six mixed vectors, then require cheap evidence for bounded expansion."""
    cue_by_owner={str(row.get('owner_id') or ''):row for row in _channel_rows(found,'scene','cue_search')
                  if float(row.get('score') or 0)>=cue_threshold}
    lexical_by_owner={str(row.get('owner_id') or ''):row for row in _channel_rows(found,'event','lexical_search')
                      if row.get('specific_terms')}
    entities={}
    for match in entity_matches:
        key=(str(match.get('owner_kind') or ''),str(match.get('owner_id') or ''))
        entities.setdefault(key,[]).append(match)
    recall_intent=bool(_RECALL_INTENT.search(query.text) or str((found.get('entity_scope') or {}).get('intent') or '')=='recall_reference')
    chosen=[];seen=set();counts=Counter()

    def prepare(row, reason):
        row=copy(row); key=(row['owner_kind'],row['owner_id'])
        cue=cue_by_owner.get(row['owner_id']) if row['owner_kind']=='scene' else None
        lexical=lexical_by_owner.get(row['owner_id']) if row['owner_kind']=='event' else None
        matches=entities.get(key,[])
        sources=list(row.get('candidate_sources') or [])
        signals=dict(row.get('signal_scores') or {})
        reasons=[reason]
        if cue:
            sources.append('scene_cue_candidate');signals['cue_cosine']=round(float(cue['score']),4)
            row['matched_cues']=list(cue.get('matched_cues') or [])
        if lexical:
            sources.append('event_lexical_candidate');signals['lexical_score']=round(float(lexical.get('score') or 0),4)
            row['specific_terms']=list(lexical.get('specific_terms') or [])
        if matches:
            sources.append('observed_entity');row['entity_handles']=matches
            signals['full_entity_matches']=len(matches)
        row['candidate_sources']=list(dict.fromkeys(sources))
        row['signal_scores']=signals
        row['entry_reasons']=reasons
        return row

    for rank,row in enumerate(ranked[:limit],1):
        key=(row['owner_kind'],row['owner_id'])
        if rank<=6:
            chosen.append(prepare(row,'base_vector_rank'));seen.add(key);counts['base_pool']+=1
            continue
        components=row.get('score_components') or {}
        strong=max((float(value) for value in components.values()),default=-2)>=body_threshold
        cue=key[0]=='scene' and key[1] in cue_by_owner
        lexical=key[0]=='event' and key[1] in lexical_by_owner
        entity=recall_intent and bool(entities.get(key))
        reason=None
        if strong:reason='body_or_passage_floor'
        elif cue and counts['cue_expansion']<3:reason='semantic_cue'
        elif lexical and counts['keyword_expansion']<3:reason='event_specific_keyword'
        elif entity and counts['entity_expansion']<3:reason='full_entity_with_recall_intent'
        if reason:
            chosen.append(prepare(row,reason));seen.add(key);counts['tail_eligible']+=1
            if reason=='semantic_cue':counts['cue_expansion']+=1
            elif reason=='event_specific_keyword':counts['keyword_expansion']+=1
            elif reason=='full_entity_with_recall_intent':counts['entity_expansion']+=1
        else:
            counts['tail_rejected']+=1

    def add_expansion(rows, owner_kind, reason, counter):
        if counts[counter]>=3 or len(chosen)>=limit:return
        ranked_by_key={(row['owner_kind'],row['owner_id']):row for row in ranked}
        for raw in rows:
            key=(owner_kind,str(raw.get('owner_id') or ''))
            row=ranked_by_key.get(key)
            if not row or key in seen:continue
            chosen.append(prepare(row,reason));seen.add(key);counts[counter]+=1
            if len(chosen)>=limit or counts[counter]>=3:return

    add_expansion(sorted(cue_by_owner.values(),key=lambda row:(-float(row['score']),str(row.get('owner_id') or ''))),
                  'scene','semantic_cue','cue_expansion')
    add_expansion(_channel_rows(found,'event','lexical_search'),'event','event_specific_keyword','keyword_expansion')
    if recall_intent:
        for owner_kind in ('scene','event'):
            entity_rows=[{'owner_id':key[1]} for key in entities if key[0]==owner_kind]
            add_expansion(entity_rows,owner_kind,'full_entity_with_recall_intent','entity_expansion')
            if counts['entity_expansion']>=3:break
    # Protect six vector entries. Use at most three slots, replacing only the
    # weakest ordinary tail when full. No lexical rank enters the reranker score.
    anchors=_anchor_candidates(snapshot,ranked,query.text,topic_hints)
    protected={r['owner_id'] for r,_ in anchors}
    for row,terms in anchors:
        key=(row['owner_kind'],row['owner_id'])
        if key in seen:continue
        if len(chosen)>=limit:
            pos=next((i for i in range(len(chosen)-1,5,-1) if chosen[i]['owner_id'] not in protected
                      and chosen[i]['entry_reasons']==['body_or_passage_floor']),None)
            if pos is None:break
            chosen.pop(pos);counts['tail_eligible']-=1;counts['anchor_displaced']+=1
        candidate=prepare(row,'document_keyword')
        candidate['candidate_sources'].append('document_keyword')
        candidate['signal_scores']['matched_keyword_count']=len(terms)
        chosen.append(candidate);seen.add(key);counts['document_keywords']+=1
    return chosen[:limit],counts


def add_related_candidate(snapshot, ranked, rows, query, policy):
    """Give one reviewed Event/Scene neighbor a scoring chance, with no bonus."""
    links=scene.related_candidates(snapshot.search.reader,
        [row['owner_id'] for row in rows], query, policy,
        limit=None, include_delivered=True)
    by_id={link['id']:link for link in links}
    owners={(row['owner_kind'],row['owner_id']) for row in rows}
    for row in ranked:
        if row['owner_id'] in by_id and (row['owner_kind'],row['owner_id']) not in owners:
            # Keep its own body/vector score. The edge is provenance, not a bonus.
            return [*rows, {**row, 'relation_candidate':by_id[row['owner_id']]}]
    return rows


def run(engine, query, result, gate, decision, embedding, *, cutoff, limit, use_passages,
        with_evidence, body_char_limit, delivered_menu_keys, recall_ablation, deadline_at=None, topic_hints=()):
    with Search(engine.settings.database,engine.settings.index) as search:
        association_enabled=read_from_store(search.reader.store)['features']['association']
        snapshot=Snapshot(search,query,engine.policy,embedding,cutoff,use_passages,engine.settings)
        mark('projection_hashes')
        if deadline_at is not None and time.monotonic() >= deadline_at:
            return {**result,'status':'skipped','reason':'hook_deadline_after_snapshot'}
        upstream=CandidateGateway()
        upstream.__dict__.update(copy(gate.engine.__dict__))
        entity_index=upstream.observed_entity_shadow_index
        if entity_index is None:
            del upstream.observed_entity_shadow_index
        upstream.passage_candidate_shadow_enabled=True
        upstream._passage_candidate_shadow_catalog=snapshot.catalog
        upstream._passage_candidate_shadow_arc_members=scope_members(search.reader)
        upstream.embedding_engine=snapshot
        upstream.passage_shadow_index=snapshot
        upstream.fact_event_semantic_index=snapshot
        upstream.cue_passage_shadow_index=snapshot
        upstream.fact_event_lexical_shadow_index=SimpleNamespace(search=snapshot.search_lexical)
        if recall_ablation=='without_cues':
            upstream.cue_passage_shadow_index=SimpleNamespace(search_by_embedding=lambda *a,**kw:{'matches':[]})
        if recall_ablation=='without_embedding':
            snapshot.whole.clear();snapshot.passages.clear()
        found=upstream.collect_signals(query.text,embedding['embedding'])
        mark('signals')
        topic_hints=tuple(t for t in topic_hints if t not in _WEAK_ANCHORS)
        if (topic_hints and found.get('status')=='not_retrieved' and
                found.get('reason')=='global_query_lacks_specific_terms' and
                not (found.get('entity_scope',{}).get('scope_anchor') or {}).get('arc_key')):
            found={**found,'status':'ok','reason':'adjacent_turn_hints'}
        if found.get('status')=='not_retrieved':
            ranked=[];all_entity_matches=[];rows=[];entry_counts=Counter()
        else:
            ranked=mixed_candidates(snapshot,found,upstream._passage_candidate_shadow_arc_members,query)
            all_entity_matches=_entity_matches(entity_index,query.text,
                {(row['owner_kind'],row['owner_id']) for row in ranked})
            rows,entry_counts=select_candidate_pool(snapshot,found,ranked,all_entity_matches,query,
                limit=engine.policy.direct_pool_limit,
                body_threshold=engine.policy.body_candidate_threshold,
                cue_threshold=engine.policy.cue_candidate_threshold,topic_hints=topic_hints)
        scope=found.get('entity_scope',{})
        result['candidate_policy']={**found.get('policy',{}),'selection_strategy':'mixed'}
        result['candidate_policy'].update(lane_quotas=None,cross_lane_score_comparison=True,
            freshness_rerank='bounded_across_mixed_pool',pool_limit=engine.policy.direct_pool_limit+int(association_enabled),
            direct_pool_limit=engine.policy.direct_pool_limit,base_vector_pool_limit=6,relation_pool_limit=int(association_enabled),
            association_enabled=association_enabled,final_order='reranker_descending',vector_floor=None if cutoff == -1 else cutoff,
            tail_body_or_passage_floor=engine.policy.body_candidate_threshold,
            cue_semantic_floor=engine.policy.cue_candidate_threshold,
            expansion_limits={'cue':3,'keyword':3,'entity':3,'document_keyword':3},cue_contributes_score=False,
            keyword_contributes_score=False,entity_contributes_score=False)
        result['candidate_retrieval']={k:found[k] for k in ('status','reason','candidate_count','entity_scope') if k in found}
        result['candidate_retrieval'].update(vector_ranked_count=len(ranked),base_pool_count=entry_counts['base_pool'],
            tail_eligible_count=entry_counts['tail_eligible'],tail_rejected_count=entry_counts['tail_rejected'],
            document_keywords=entry_counts['document_keywords'],keyword_replacements=entry_counts['anchor_displaced'],
            cue_expansion_count=entry_counts['cue_expansion'],keyword_expansion_count=entry_counts['keyword_expansion'],
            entity_expansion_count=entry_counts['entity_expansion'],actual_candidate_count=len(rows),
            candidate_count=len(rows),snapshot_suppressed=dict(snapshot.suppressed))
        row_keys={(r['owner_kind'],r['owner_id']) for r in rows}
        owner_matches=[match for match in all_entity_matches
                       if (str(match.get('owner_kind') or ''),str(match.get('owner_id') or '')) in row_keys]
        surface=upstream._typed_surface_reranker_gate(query.text,scope,gate.debug(decision,user_utterance=query.user_utterance),
                    candidates=rows,owner_entity_matches=owner_matches)
        result['surface_reranker_gate']={**surface,'entity_scope':scope}
        mark('selection')
        if surface.get('applied') or found.get('status')=='not_retrieved':
            return {**result,'status':'skipped','reason':found.get('reason') or surface['reason']}
        if association_enabled:
            rows=add_related_candidate(snapshot,ranked,rows,query,engine.policy)
            if len(rows)>result['candidate_retrieval']['actual_candidate_count']:
                rows[-1]['candidate_sources']=list(dict.fromkeys([*(rows[-1].get('candidate_sources') or []),'reviewed_scene_relation']))
                rows[-1]['entry_reasons']=['reviewed_scene_relation']
                rows[-1].setdefault('signal_scores',{})['relation_candidate']=1
            result['candidate_retrieval']['candidate_count']=len(rows)
            result['candidate_retrieval']['actual_candidate_count']=len(rows)
        rows=[row for row in rows if row['owner_kind']!='event' or snapshot.catalog[row['owner_id']]['recallable']]
        if query.user_utterance:
            before=len(rows)
            rows=[row for row in rows if not _literal_mismatch(query.text,snapshot.catalog[row['owner_id']])]
            result['candidate_retrieval']['analogy_rejections']=before-len(rows)
            if re.search(r'[我你](?:写|创作|连载)的(?:那|这)?(?:本|篇|部|个)?(?:小说|故事|作品|同人文|文章)',query.text) and re.search('名字|书名|叫什|标题',query.text):
                # Only trim obvious reader-only title references, never infer authorship.
                def reader_only(row):
                    body=snapshot.catalog[row['owner_id']]['body']
                    return ('《' in body and re.search('读过|看过|喜欢|推荐|读了|讨论|探讨',body)
                            and not re.search('写|创作|连载|笔下|执笔|作者',body))
                rows=[row for row in rows if not reader_only(row)]
        admission_scope={**scope,'operator':'none'}
        rerank_query=resolve_person_references(query.text,upstream.identity) if query.user_utterance else query.text
        # A pronoun is ambiguous. Confirm a shared anchor in eligible text before
        # submitting a rerank; never send a previous utterance as the query.
        if topic_hints:
            catalog=snapshot.catalog
            def names(row,term):
                doc=catalog[row['owner_id']]
                return term in doc['body'] or term in doc['title']
            anchors=[t for t in topic_hints if any(names(r,t) for r in rows)
                     and sum(names(r,t) for r in ranked)<=max(3,len(ranked)*.05)]
            if anchors:
                rows=[r for r in rows if any(names(r,t) for t in anchors)]
                rerank_query='（话题：'+'、'.join(anchors)+'）'+rerank_query
            # Hints only narrow a valid pool when they independently match. If
            # they do not, keep the original candidate pool and query intact.
            result['candidate_retrieval']['adjacent_anchor_count']=len(anchors)
        result['candidate_retrieval'].update(actual_candidate_count=len(rows),candidate_count=len(rows))
        admission=evaluate_typed_admission_shadow(query.text,admission_scope,rows,direct_threshold=engine.policy.direct_threshold)
        scores={}
        if admission['mode']=='direct_evidence_rerank' and rows and engine.reranker:
            remaining=deadline_at-time.monotonic() if deadline_at is not None else None
            if remaining is not None and remaining < (.45 if _hook_clock.get() is not None else 1.8):
                return {**result,'status':'skipped','reason':'hook_deadline_before_reranker','admission':admission}
            from .passages import regions
            documents=[{'ref':upstream._typed_owner_ref(row),'title':snapshot.objects[row['owner_id']]['document']['title'], 'body':'',
                        'source_body':snapshot.objects[row['owner_id']]['document']['body_md'],
                        'source_regions':regions(snapshot.objects[row['owner_id']]['document']),
                        'body_char_limit':body_char_limit,
                        'source_passages':snapshot.passages.get(row['owner_id'], []),
                        'rerank_text':memory_document(snapshot.objects[row['owner_id']]['document'],
                            snapshot.passages.get(row['owner_id'], []))} for row in rows]
            from ..adapters.reranker import RerankerClient, RerankerProviderError
            try:
                if remaining is not None and isinstance(engine.reranker,RerankerClient):
                    import httpx
                    with httpx.Client(timeout=max(.05,deadline_at-time.monotonic()-.15)) as transport:
                        scores=engine.reranker(rerank_query,documents,client=transport)
                else:
                    scores=engine.reranker(rerank_query,documents)
            except RerankerProviderError as exc:
                result['reranker_error']=exc.code
            except ValueError:
                result['reranker_error']='provider_score_unavailable'
            mark('rerank')
            admission=evaluate_typed_admission_shadow(query.text,admission_scope,rows,rerank_scores=scores,
                                                       direct_threshold=engine.policy.direct_threshold)
        result['admission']={**admission,'rerank_query':query.text if topic_hints else rerank_query}
        result['candidates']=admission['candidates']
        result['candidate_scores']=[{'ref':upstream._typed_owner_ref(row),'title':row['title'],
            'vector_score':row['score'],'score_channels':row.get('score_components',{}),
            'candidate_sources':row.get('candidate_sources',[]),'signal_scores':row.get('signal_scores',{}),
            'entry_reasons':row.get('entry_reasons',[]),
            'freshness':row.get('freshness'),'candidate_rank_score':row.get('rerank_score'),
            'time_bonus':round((row.get('rerank_score') or 0)-(row.get('score') or 0),4) if row.get('score') is not None else None,
            'reranker_score':scores.get(upstream._typed_owner_ref(row)),
            'candidate_origin':'relation' if row.get('relation_candidate') else 'direct',
            'relation_candidate':row.get('relation_candidate')} for row in rows]
        admitted=set(admission['selected_refs'])
        maximum=min(limit,engine.policy.max_cards)
        if admission['mode']=='timeline_scope_material':
            admitted=set(admission['material_refs'])
            selected=sorted((r for r in rows if upstream._typed_owner_ref(r) in admitted),
                            key=lambda r:(r['memory_date'],upstream._typed_owner_ref(r)))[-maximum:]
        else:
            eligible=[r for r in rows if upstream._typed_owner_ref(r) in admitted]
            if admission['mode']=='direct_evidence_rerank':
                eligible.sort(key=lambda r:-scores[upstream._typed_owner_ref(r)])
            selected=eligible[:maximum]
        result['pre_cooldown_selected_refs']=[upstream._typed_owner_ref(row) for row in selected]
        suppressed=Counter();hits=[]
        reasons={row['ref']:row['reason'] for row in admission['candidates']}
        for row in selected:
            ref=upstream._typed_owner_ref(row)
            if ref in query.delivered_ids:
                suppressed['already_delivered']+=1;continue
            obj=search.reader.read(row['owner_id'],with_evidence=with_evidence)
            if not obj['readable'] or not obj['surface_state']['can_surface']:
                suppressed['state_changed_before_read']+=1;continue
            if obj['document']['revision']!=snapshot.objects[row['owner_id']]['document']['revision']:
                suppressed['revision_changed_before_read']+=1;continue
            hits.append({'id':row['owner_id'],'kind':row['owner_kind'],'object':obj,'score':row['score'],
                         'method':'cosine','admission':reasons[ref],'freshness':row.get('freshness'),
                         'rerank_score':scores.get(ref),'score_channels':row.get('score_components',{}),
                         'body_excerpt':getattr(scores,'evidence',{}).get(ref)})
        result['selected_refs']=[hit['kind']+':'+hit['id'] for hit in hits]
        result['pools']={kind:{'method':'cosine','items':[h for h in hits if h['kind']==kind]} for kind in ('event','scene')}
        result['suppressed']=dict(suppressed)
        result['related_candidates']=scene.related_candidates(search.reader,[h['id'] for h in hits],query,engine.policy)
        result.update(render(hits,reader=search.reader,body_char_limit=body_char_limit,
                    scope_arc_key=(scope.get('scope_anchor') or {}).get('arc_key',''),delivered_menu_keys=delivered_menu_keys,
                    related_candidates=result['related_candidates']))
        return {**result,'status':'matched' if hits else 'no_match'}
