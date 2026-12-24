"""Persistent changed-owner queue; provider failures leave work pending."""

from .index_safety import guarded_index, IndexBlocked
import logging
import threading
import time

from .. import background_retry
from ..adapters.embedding import EmbeddingPermanentError

from ..core.store import Store
from .index import refresh_index
from .vectors import fill_vectors
from .passages import fill_passages, prepare_passages
from .entities import rebuild_entities
from .policy import RecallPolicy


def _old_cue_attempts(index):
    # Upgrade existing attempts created before the durable wakeup was added.
    from contextlib import closing
    import sqlite3
    path=index.with_name('memory_cue_passage_embeddings.sqlite')
    if not path.is_file():
        return False
    with closing(sqlite3.connect(path.resolve().as_uri()+'?mode=ro',uri=True)) as db:
        return (db.execute("SELECT 1 FROM sqlite_master WHERE name='memory_cue_passage_attempts'").fetchone()
                and db.execute('SELECT 1 FROM memory_cue_passage_attempts LIMIT 1').fetchone())


def _refresh_legacy(settings, *, changed):
    # Configured tagging runs its own refresh. The legacy binder needs a wakeup
    # even after all changed documents have been acknowledged.
    from ..deployment import task_model
    if not (settings.embedding and settings.background.get('germany_config_file')
            and settings.recall.get('germany_policy_file')) or task_model(settings.database,'operit_tagging'):
        return
    import asyncio
    from .legacy_indexes import refresh
    key = 'legacy-cues'
    signature = str(settings.index)
    with Store(settings.database) as store, store.transaction(immediate=True):
        if not changed and not store.conn.execute(
                'SELECT 1 FROM background_retries WHERE task_key=?', (key,)).fetchone() and not _old_cue_attempts(settings.index):
            return
        token = background_retry.claim(store.conn, key, signature)
        if not token:
            return
    try:
        report = asyncio.run(refresh(settings))
        retry = bool(report['cues'].get('failed_scenes'))
        error = None
    except Exception as exc:
        retry, error = True, exc
        logging.getLogger(__name__).warning('Legacy index refresh deferred (%s)', type(exc).__name__)
    with Store(settings.database) as store, store.transaction(immediate=True):
        if background_retry.owns(store.conn, key, token):
            if retry:
                background_retry.failed(store.conn, key, signature, error)
            else:
                background_retry.succeeded(store.conn, key, signature)


@guarded_index
def update_pending(settings, *, client=None):
    from ..configured_models import EmbeddingPreparationRequired, effective_settings, recall_settings
    policy=RecallPolicy.from_config(recall_settings(settings))
    try:
        effective = effective_settings(settings)
    except EmbeddingPreparationRequired:
        from ..configured_models import prepare_selected
        prepare_selected(settings, queue_documents=True)
        effective = effective_settings(settings)
    if effective.index is None:
        return {'status':'pending','updated':0}
    with Store(settings.database) as store:
        background_retry.initialize(store.conn)
        rows=store.conn.execute("""SELECT q.* FROM index_outbox q LEFT JOIN background_retries r
            ON r.task_key='index:'||q.sequence WHERE r.retry_at IS NULL OR r.retry_at<=?
            ORDER BY q.sequence LIMIT ?""", (time.time(),500 if policy.index_catch_up else 100)).fetchall()
    if not rows:
        _refresh_legacy(effective, changed=False)
        return {'status':'current','updated':0}
    ids={row['document_id'] for row in rows}
    from .passage_layouts import prepare_layouts
    prepare_layouts(settings, ids)
    settings = effective
    refresh_index(settings.database,settings.index,ids)
    prepare_passages(settings, document_ids=ids)
    failed = {}
    if settings.embedding or client is not None:
        # A rejected input can be isolated. A rate limit or network outage
        # affects the provider, so leave the entire operation on backoff.
        groups = [sorted(ids)]
        splits = 0
        while groups:
            group = groups.pop()
            try:
                fill_vectors(settings,document_ids=group,client=client,with_coverage=False)
                if policy.passages_enabled:
                    fill_passages(settings,document_ids=group,client=client,with_coverage=False)
            except EmbeddingPermanentError as error:
                if getattr(error,'status_code',None) not in (400,413,422):
                    raise
                if len(group)>1 and splits<10:
                    middle=len(group)//2
                    groups.extend((group[middle:],group[:middle]))
                    splits+=1
                else:
                    failed.update(dict.fromkeys(group,error))
    from ..compat.entity_scope import update_scope
    entities=update_scope(settings)
    rebuild_entities(settings,legacy_rows=entities,document_ids=ids)
    _refresh_legacy(settings, changed=True)
    with Store(settings.database) as store, store.transaction(immediate=True):
        # Acknowledging only selected sequences preserves retries and concurrent edits.
        for row in rows:
            key='index:'+str(row['sequence'])
            if row['document_id'] in failed:
                background_retry.failed(store.conn,key,row['document_id'],failed[row['document_id']])
            else:
                background_retry.succeeded(store.conn,key,row['document_id'])
                store.conn.execute('DELETE FROM index_outbox WHERE sequence=?',(row['sequence'],))
        remaining=store.conn.execute('SELECT count(*) FROM index_outbox').fetchone()[0]
    return {'status':'partial' if failed else 'updated','updated':len(ids)-len(failed),
            'remaining':remaining,'catch_up':policy.index_catch_up and not failed}


class IndexWorker:
    def __init__(self,settings):
        self.settings=settings
        self.stop=threading.Event()
        self.thread=threading.Thread(target=self.run,name='serein-index',daemon=True)

    def run(self):
        while not self.stop.is_set():
            delay=5
            try:
                if self.settings.index is None:
                    from ..deployment import task_model
                    if not task_model(self.settings.database,'embedding'):
                        self.stop.wait(delay)
                        continue
                result=update_pending(self.settings, background_poll=True)
                if result.get('catch_up') and result.get('remaining',0):delay=.1
                elif result.get('updated') and not self.stop.is_set():
                    # Outside the guarded (potentially billed) operation.
                    from .warmup import after_update
                    after_update(self.settings)
            except IndexBlocked:
                pass  # The next due poll resumes the durable retry state.
            except Exception:
                logging.getLogger(__name__).warning('Index update deferred; inspect persisted index status')
            self.stop.wait(delay)
