"""Disposable local retrieval index; canonical state is checked on every query.

No model calls, injection, or writes to the canonical database occur here.
"""

from collections import Counter
import gzip
import json
import math
from pathlib import Path
import re
import sqlite3

from ..core.reader import Reader
from ..core.store import digest, encode


APPLICATION_ID = 0x53524931
REMOVED_TABLE = 'lifecycle_removed_documents'
PROFILE_KEYS = ("model", "provider_host", "document_instruction", "query_instruction", "max_chars")


def confirmed_deleted(store):
    ids = {row[0] for row in store.conn.execute("SELECT id FROM documents WHERE lifecycle='deleted'")}
    # A tombstone cannot override a live restored row; absence alone is not proof.
    ids.update(row[0] for row in store.conn.execute(
        'SELECT t.document_id FROM deletions t LEFT JOIN documents d ON d.id=t.document_id WHERE d.id IS NULL'))
    return ids


def remember_deleted(conn, ids):
    if not ids:
        return
    exists = conn.execute("SELECT 1 FROM sqlite_master WHERE name=? AND type='table'", (REMOVED_TABLE,)).fetchone()
    previous = {row[0] for row in conn.execute(f'SELECT id FROM {REMOVED_TABLE}')} if exists else set()
    new = set(ids) - previous
    if new:
        conn.execute(f'CREATE TABLE IF NOT EXISTS {REMOVED_TABLE}(id TEXT PRIMARY KEY)')
        conn.executemany(f'INSERT INTO {REMOVED_TABLE} VALUES (?)', [(key,) for key in new])


def check_index(conn):
    if (conn.execute('PRAGMA application_id').fetchone()[0] != APPLICATION_ID
            or conn.execute('PRAGMA user_version').fetchone()[0] != 1):
        raise ValueError('Not a supported Serein search index')
    if not conn.execute("SELECT 1 FROM settings WHERE key='build_counts'").fetchone():
        raise ValueError('Search index build did not complete')


def tokens(text):
    """Chinese adjacent pairs and Unicode word runs, not semantic segmentation."""
    result = []
    for word in re.findall(r"[\u3400-\u9fff]+|[^\W_\u3400-\u9fff]+", text.casefold()):
        if "\u3400" <= word[0] <= "\u9fff":
            result.extend(word[i:i + 2] for i in range(len(word) - 1))
        else:
            result.append(word)
    return list(dict.fromkeys(result))


def content_stamp(document):
    return digest(encode({key: document[key] for key in
                          ("id", "kind", "revision", "title", "body_md", "metadata")}))


def unit_vector(vector, dimension):
    if (not isinstance(vector, list) or len(vector) != dimension or dimension < 1
            or any(type(v) not in (int, float) or not math.isfinite(v) for v in vector)):
        raise ValueError("Embedding must contain finite numbers with the declared dimension")
    length = math.hypot(*vector)
    if not length or not math.isfinite(length):
        raise ValueError("Embedding must have a finite nonzero norm")
    return [v / length for v in vector]


def legacy_vector_matches(document, row, profile):
    """Legacy hash wire format only; retrieval does not depend on legacy policy."""
    if not document or document["kind"] != "event" or row["item_type"] != "event":
        return False
    meta = document["metadata"]
    if any(key not in meta for key in ("item_id", "item_type", "fingerprint", "body")):
        return False
    if meta["body"] != document["body_md"] or meta["item_id"] != document["id"]:
        return False
    stamp = {"schema": 1, "profile": {key: profile[key] for key in
                                    ("model", "document_instruction", "max_chars")},
             **{key: meta[key] for key in ("item_id", "item_type", "fingerprint", "body")}}
    expected = digest(json.dumps(stamp, ensure_ascii=False, sort_keys=True))
    return row["source_hash"] == expected and row["model"] == profile["model"]


def build_index(database, index, *, event_cache=None):
    """Build a new independent artifact. Existing files are never overwritten."""
    index = Path(index)
    cache = None
    if event_cache:
        with gzip.open(event_cache, "rt", encoding="utf-8") as file:
            cache = json.load(file)
        profile = {key: cache["profile"][key] for key in PROFILE_KEYS}
    counts = Counter()
    with Reader(database) as reader:
        with index.open("xb"):
            pass
        conn = sqlite3.connect(index)
        try:
            conn.executescript(f"""
                PRAGMA application_id={APPLICATION_ID};
                PRAGMA user_version=1;
                CREATE TABLE documents(id TEXT PRIMARY KEY, kind TEXT NOT NULL, stamp TEXT NOT NULL);
                CREATE VIRTUAL TABLE terms USING fts5(id UNINDEXED, title, body);
                CREATE TABLE vectors(id TEXT PRIMARY KEY, embedding TEXT NOT NULL, dimension INTEGER NOT NULL);
                CREATE TABLE settings(key TEXT PRIMARY KEY, value TEXT NOT NULL);
            """)
            # All reads in this build refer to the same canonical snapshot.
            reader.store.conn.execute("BEGIN")
            with conn:
                for row in reader.store.conn.execute("SELECT id FROM documents WHERE lifecycle!='deleted' ORDER BY id"):
                    doc = reader.store.read(row["id"])
                    conn.execute("INSERT INTO documents VALUES (?,?,?)", (doc["id"], doc["kind"], content_stamp(doc)))
                    conn.execute("INSERT INTO terms VALUES (?,?,?)",
                                 (doc["id"], " ".join(tokens(doc["title"] or "")), " ".join(tokens(doc["body_md"]))))
                    counts[doc["kind"]] += 1
                remember_deleted(conn, confirmed_deleted(reader.store))
                if cache:
                    conn.execute("INSERT INTO settings VALUES ('embedding_profile',?)", (encode(profile),))
                    dimension = None
                    for row in cache["event_vectors"]:
                        doc = reader.store.read(row["item_id"])
                        indexed = conn.execute("SELECT 1 FROM documents WHERE id=?", (row["item_id"],)).fetchone()
                        if not indexed or not legacy_vector_matches(doc, row, profile):
                            counts["vectors_rejected"] += 1
                            continue
                        try:
                            vector = unit_vector(json.loads(row["embedding"]), row["dimension"])
                        except (ValueError, TypeError):
                            counts["vectors_rejected"] += 1
                            continue
                        if dimension is not None and dimension != len(vector):
                            raise ValueError("Cache mixes embedding dimensions")
                        dimension = len(vector)
                        conn.execute("INSERT INTO vectors VALUES (?,?,?)", (doc["id"], encode(vector), dimension))
                        counts["event_vectors"] += 1
                    conn.execute("INSERT INTO settings VALUES ('embedding_dimension',?)", (encode(dimension),))
                conn.execute("INSERT INTO settings VALUES ('build_counts',?)", (encode(dict(counts)),))
        finally:
            conn.close()
    return {"index": str(index), "counts": dict(counts), "canonical_writes": 0,
            "remote_embedding_calls": 0}


def refresh_index(database, index, document_ids):
    """Apply committed changes to the disposable index; no canonical writes."""
    with Search(database, index):
        pass
    conn = sqlite3.connect(Path(index).resolve().as_uri() + "?mode=rw", uri=True)
    try:
        conn.execute("BEGIN IMMEDIATE")
        optional={row[0] for row in conn.execute("SELECT name FROM sqlite_master WHERE type='table'")}
        with Reader(database) as reader:
            reader.store.conn.execute("BEGIN")
            deleted = set()
            for document_id in set(document_ids):
                doc = reader.store.read(document_id)
                if ((doc and doc['lifecycle'] == 'deleted') or (not doc and reader.store.conn.execute(
                        'SELECT 1 FROM deletions WHERE document_id=?', (document_id,)).fetchone())):
                    deleted.add(document_id)
                old = conn.execute("SELECT stamp FROM documents WHERE id=?", (document_id,)).fetchone()
                if doc and doc["lifecycle"] != "deleted" and old and old[0] == content_stamp(doc):
                    continue
                conn.execute("DELETE FROM terms WHERE id=?", (document_id,))
                conn.execute("DELETE FROM vectors WHERE id=?", (document_id,))
                for table in ('passages','passage_owners','entity_observations'):
                    if table in optional:
                        conn.execute(f'DELETE FROM {table} WHERE document_id=?',(document_id,))
                conn.execute("DELETE FROM documents WHERE id=?", (document_id,))
                if doc and doc["lifecycle"] != "deleted":
                    conn.execute("INSERT INTO documents VALUES (?,?,?)", (doc["id"], doc["kind"], content_stamp(doc)))
                    conn.execute("INSERT INTO terms VALUES (?,?,?)",
                                 (doc["id"], " ".join(tokens(doc["title"])), " ".join(tokens(doc["body_md"]))))
            remember_deleted(conn, deleted)
        conn.commit()
    finally:
        conn.close()


def _batches(keys, size):
    for start in range(0, len(keys), size):
        batch = keys[start:start + size]
        yield ','.join('?' for _ in batch), batch


def _semantic_vectors(conn, documents, passages):
    """Borrow decoded vectors without replacing the interactive recall cache.

    Cold reads finish a small SQL statement before decoding or scoring. In
    rollback-journal mode an open cursor would block commits for the scan.
    """
    from .typed_surface import borrowed_vector_rows, _decode_vector
    stamps = {key: doc['stamp'] for key, doc in documents.items()}
    warm, whole, parts = borrowed_vector_rows(conn, stamps, passages)
    for key, vector in whole:
        yield key, None, vector
    missing = [key for key in stamps if key not in warm]
    for marks, keys in _batches(missing, 32):
        rows = conn.execute(
            'SELECT v.id,d.stamp,v.embedding FROM vectors v JOIN documents d ON d.id=v.id '
            f'WHERE v.id IN ({marks})', keys).fetchall()
        for key, stamp, raw in rows:
            if stamps[key] == stamp:
                yield key, None, _decode_vector(raw)
    if not passages:
        return
    for key, part, vector in parts:
        yield key, part, vector
    # A single long document can contain many passages. Page by vector,
    # using the covering (document_id, ordinal) index to find its rowids.
    for marks, keys in _batches(missing, 400):
        rowids = [row[0] for row in conn.execute(
            f'SELECT rowid FROM passages WHERE document_id IN ({marks})', keys)]
        for placeholders, ids in _batches(rowids, 32):
            rows = conn.execute(
                'SELECT document_id,stamp,ordinal,start_offset,end_offset,embedding '
                f'FROM passages WHERE rowid IN ({placeholders}) AND embedding IS NOT NULL', ids).fetchall()
            for row in rows:
                key = row['document_id']
                if stamps.get(key) == row['stamp'] and key not in warm:
                    yield key, row, _decode_vector(row['embedding'])


def _semantic_candidates(conn, vector, kind, candidate_ids, passages, min_cosine):
    from .typed_surface import _dot
    kinds = {kind} if kind else {'event', 'scene'}
    documents = {row['id']: dict(row) for row in conn.execute('SELECT id,kind,stamp FROM documents')
                 if row['kind'] in kinds and (candidate_ids is None or row['id'] in candidate_ids)}
    merged = {}
    for key, part, stored in _semantic_vectors(conn, documents, passages):
        if stored is None:
            continue
        score = _dot(vector, stored)
        if key not in merged:
            merged[key] = {**documents[key], 'score': score, 'score_channels': {}}
        item = merged[key]
        channels = item['score_channels']
        if part is None:
            channels['whole'] = score
        else:
            previous = channels.get('passage')
            # The original passage scan broke ties in SQLite insertion order.
            # Warm rows are ordered by ordinal, which can differ after edits.
            if score == previous:
                first = conn.execute('SELECT ordinal FROM passages WHERE document_id=? '
                                     'AND ordinal IN (?,?) ORDER BY rowid LIMIT 1',
                                     (key, item['passage']['ordinal'], part['ordinal'])).fetchone()
                if not first or first[0] != part['ordinal']:
                    continue
            if previous is None or score >= previous:
                channels['passage'] = score
                item['passage'] = {name: part[name] for name in ('ordinal','start_offset','end_offset')}
        item['score'] = max(item['score'], score)
    return sorted((item for item in merged.values() if item['score'] >= min_cosine),
                  key=lambda row: (-row['score'], row['id']))


class Search:
    def __init__(self, database, index):
        self.reader = Reader(database)
        try:
            self.conn = sqlite3.connect(Path(index).resolve().as_uri() + "?mode=ro", uri=True)
            self.conn.row_factory = sqlite3.Row
            check_index(self.conn)
            tables={row[0] for row in self.conn.execute("SELECT name FROM sqlite_master WHERE type='table'")}
            self.has_passages = 'passages' in tables
            self.has_entities = 'entity_observations' in tables
        except Exception:
            if hasattr(self, "conn"):
                self.conn.close()
            self.reader.store.close()
            raise

    def __enter__(self):
        return self

    def __exit__(self, *args):
        self.conn.close()
        self.reader.store.close()

    def checked_document(self, row, mode, suppressed):
        """Read only a current, visible revision matching its indexed content."""
        current = self.reader.read(row["id"], kind=row["kind"], with_evidence=False)
        if not current["readable"]:
            suppressed[current["status"]] += 1
            return None
        if mode == "surface" and not current["surface_state"]["can_surface"]:
            suppressed.update(current["surface_state"]["reasons"])
            return None
        if content_stamp(current["document"]) != row["stamp"]:
            suppressed["stale_content_rebuild_required"] += 1
            return None
        return current

    def search(self, query, *, kind=None, mode="surface", limit=10, with_evidence=False,
               query_embedding=None, min_cosine=None, use_passages=False, candidate_ids=None,
               keyword_fallback=False, count_all=True):
        """Return current eligible objects, not proof of successful injection.

        Surface mode permits only current surfaceable Event/Scene. Explicit lookup
        can read archived objects and Narrative when specifically requested.
        Query embeddings require exact query/profile and a caller-chosen cutoff.
        Optional candidate_ids restrict the pool before the result limit; all
        current readability and content-stamp checks still apply.
        Set count_all=False for consumers of items alone. Candidate and
        suppression counts then cover only rows examined to fill the page.
        """
        if kind not in {None, "scene", "event", "narrative"} or mode not in {"surface", "lookup"}:
            raise ValueError("Unsupported search kind or mode")
        if not 1 <= limit <= 100:
            raise ValueError("limit must be 1..100")
        candidate_ids = None if candidate_ids is None else set(candidate_ids)
        if kind == "narrative" and mode != "lookup":
            raise ValueError("Narrative search requires explicit lookup mode")
        query_terms = tokens(query)
        result = {"query": query, "mode": mode, "method": "cosine" if query_embedding is not None else "lexical",
                  "status": "no_match", "items": [], "candidates": 0, "suppressed": {},
                  "injected": False, "semantic_coverage": "indexed_objects_only" if query_embedding is not None else None}
        if not query.strip() or (query_embedding is None and not query_terms):
            return {**result, "status": "empty_or_unsupported_query"}
        if query_embedding is not None:
            stored = self.conn.execute("SELECT value FROM settings WHERE key='embedding_profile'").fetchone()
            if (stored is None or query_embedding.get("profile") != json.loads(stored[0])
                    or query_embedding.get("query") != query):
                raise ValueError("Query embedding must match this query and the complete cached profile")
            if min_cosine is None or not math.isfinite(min_cosine) or not -1 <= min_cosine <= 1:
                raise ValueError("Vector queries require an explicit min_cosine in [-1,1]; it is not a confidence score")
            dimension = json.loads(self.conn.execute("SELECT value FROM settings WHERE key='embedding_dimension'").fetchone()[0])
            if dimension is None:
                return result
            vector = unit_vector(query_embedding["embedding"], dimension)
            candidates = _semantic_candidates(self.conn, vector, kind, candidate_ids,
                                              use_passages and self.has_passages, min_cosine)
        else:
            expression = " AND ".join('"' + term.replace('"', '""') + '"' for term in query_terms)
            candidates = self.conn.execute(
                "SELECT d.*, -bm25(terms,0,3,1) AS score FROM terms JOIN documents d ON d.id=terms.id "
                "WHERE terms MATCH ? ORDER BY bm25(terms,0,3,1),d.id", (expression,)).fetchall()
        suppressed = Counter()
        canonical = self.reader.store.conn
        canonical.execute("BEGIN")
        try:
            for row in candidates:
                if query_embedding is None:
                    if candidate_ids is not None and row['id'] not in candidate_ids:
                        continue
                    if row["kind"] not in ({kind} if kind else {"event", "scene"}):
                        continue
                result["candidates"] += 1
                current = self.checked_document(row, mode, suppressed)
                if current is None:
                    continue
                if len(result["items"]) < limit:
                    if with_evidence:
                        current = self.reader.read(row["id"], kind=row["kind"], with_evidence=True)
                    hit={"id": row["id"], "kind": row["kind"], "score": row["score"], "object": current}
                    if query_embedding is not None:
                        hit['score_channels']=row['score_channels']
                        if row.get('passage'): hit['passage']=row['passage']
                    result["items"].append(hit)
                    if not count_all and len(result["items"]) == limit:
                        break
        finally:
            canonical.rollback()
        result["suppressed"] = dict(suppressed)
        result["status"] = "matched" if result["items"] else "no_match"
        # Explicit manual lookup may contain alternative names/topics. Keep
        # strict matches first; only broaden an empty eligible result, never
        # an automatic surface request. Each keyword retains all its tokens.
        keywords=list(dict.fromkeys(re.split(r'[\s,，、;；]+', query.strip())))
        keywords=[word for word in keywords if tokens(word)]
        if keyword_fallback and query_embedding is None and not result['items'] and len(keywords)>1:
            if len(keywords)>12:
                raise ValueError('Use at most 12 separated memory keywords')
            found, matches, ranks = {}, {}, Counter()
            for keyword in keywords:
                page=self.search(keyword,kind=kind,mode=mode,limit=100,
                                 with_evidence=with_evidence,candidate_ids=candidate_ids)
                for rank,hit in enumerate(page['items'],1):
                    found[hit['id']]=hit
                    matches.setdefault(hit['id'],[]).append(keyword)
                    ranks[hit['id']]+=1/(60+rank)
            ranked=sorted(found,key=lambda key:(-len(matches[key]),-ranks[key],key))
            result.update(match_mode='keyword_fallback',candidates=len(found),
                          items=[{**found[key],'match_mode':'keyword_fallback',
                                  'matched_keywords':matches[key]} for key in ranked[:limit]])
            result['status']='matched' if result['items'] else 'no_match'
        return result
