"""Transaction-local invalidation markers in the *disposable* index only.

Document stamps cannot track e.g. filling a previously NULL passage or a
provider backfill without a revision. Store a small random generation per
owner, not vectors or text. Every SQLite writer participates. No chronological
counter, timestamp or high-water mark can alias a diverging restored branch.
The reader never creates anything; unsupported layouts use full invalidation.
"""
from contextlib import closing
import logging
from pathlib import Path
import sqlite3

from .index import check_index

_TABLE = 'serein_vector_epochs_v1'
_CREATE = f'CREATE TABLE {_TABLE}(owner TEXT PRIMARY KEY NOT NULL, token BLOB NOT NULL) WITHOUT ROWID'


def _triggers():
    for table, column in (('documents','id'), ('vectors','id'), ('passages','document_id')):
        for event in ('INSERT','UPDATE','DELETE'):
            name = f'{_TABLE}_{table}_{event.lower()}'
            if table == 'documents':
                statements = []
                if event != 'INSERT':
                    statements.append(f'DELETE FROM {_TABLE} WHERE owner=OLD.id;')
                if event != 'DELETE':
                    statements.append(f'INSERT INTO {_TABLE}(owner,token) VALUES(NEW.id,randomblob(16)) '
                                      'ON CONFLICT(owner) DO UPDATE SET token=excluded.token;')
            else:
                refs = [f'{side}.{column}' for side in ('OLD','NEW')
                        if (side,event) not in (('OLD','INSERT'), ('NEW','DELETE'))]
                statements = [f"UPDATE {_TABLE} SET token=randomblob(16) WHERE owner IN ({','.join(refs)});"]
            yield name, f'CREATE TRIGGER {name} AFTER {event} ON {table} BEGIN '+ ' '.join(statements) + ' END'


_DDL = {_TABLE: _CREATE, **dict(_triggers())}


def _installed(db):
    return dict(db.execute("SELECT name,sql FROM sqlite_master WHERE name GLOB ?", (_TABLE+'*',)))


def install(path):
    """Only called in a writable host. Never replace existing or partial DDL."""
    with closing(sqlite3.connect(Path(path).resolve().as_uri()+'?mode=rw', uri=True, timeout=.25)) as db:
        check_index(db)
        existing = _installed(db)
        if existing:
            return existing == _DDL
        if not db.execute("SELECT 1 FROM sqlite_master WHERE name='passages' AND type='table'").fetchone():
            return False
        with db:
            db.execute('BEGIN IMMEDIATE')
            if _installed(db):
                return _installed(db) == _DDL
            for sql in _DDL.values():
                db.execute(sql)
            db.execute(f'INSERT INTO {_TABLE} SELECT id,randomblob(16) FROM documents')
            if _installed(db) != _DDL:
                raise ValueError('Unexpected vector marker schema')
    return True


def setup(settings):
    """Optional: failure must never pause indexing or consume a provider retry."""
    if not settings.writable:
        return False
    try:
        from ..configured_models import effective_settings
        selected = effective_settings(settings)
        if not (selected.index and selected.embedding and selected.index.is_file()):
            return False
        return install(selected.index)
    except Exception:
        logging.getLogger(__name__).warning('Vector markers unavailable; retaining full invalidation')
        return False


def snapshot(db):
    """Read tags in the same pinned transaction as their vector payloads."""
    if _installed(db) != _DDL:
        return None, {}
    contract = (db.execute('PRAGMA schema_version').fetchone()[0],
                tuple(tuple(r) for r in db.execute(
                    "SELECT key,value FROM settings WHERE key IN ('embedding_dimension','embedding_profile') ORDER BY key")))
    tags = {key:(stamp,token) for key,stamp,token in db.execute(
        f'SELECT d.id,d.stamp,e.token FROM documents d JOIN {_TABLE} e ON e.owner=d.id')
        if isinstance(token,bytes) and len(token)==16}
    return contract, tags
