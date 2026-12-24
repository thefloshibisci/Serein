"""Serialize index work and persist retry timing across processes and restarts."""
from contextvars import ContextVar
from contextlib import closing
from functools import wraps
import json
import time
from uuid import uuid4

from ..core.store import Store, encode
from ..file_lock import exclusive_lock
from ..background_retry import retry_delay

NAME = 'embedding_index_safety'
_active = ContextVar('embedding_index_operation', default=None)


class IndexBlocked(ValueError):
    pass


def _initial():
    return dict(status='ready', attempts=0, max_attempts=None,
                retry_at=None, reason=None, recovery_token=None, retry_policy='automatic')


def _read(store):
    row = store.conn.execute('SELECT value_json FROM background_state WHERE name=?', (NAME,)).fetchone()
    state = json.loads(row[0]) if row else _initial()
    state.update(max_attempts=None, retry_policy='automatic')
    return state


def _write(store, state):
    store.conn.execute('INSERT OR REPLACE INTO background_state VALUES (?,?)', (NAME, encode(state)))


def index_status(database):
    with Store(database, read_only=True) as store:
        state = _read(store)
        pending = store.conn.execute('SELECT count(*) FROM index_outbox').fetchone()[0]
    return {**state, 'pending': pending}


def _lock(database):
    return exclusive_lock(str(database.resolve()) + '.embedding-index.lock')


def resume_index(database, expected_token):
    try:
        with _lock(database), Store(database) as store:
            with store.transaction(immediate=True):
                state = _read(store)
                if state['recovery_token'] != expected_token or state['status'] not in ('paused', 'running', 'backoff'):
                    raise IndexBlocked('Index recovery state changed; refresh status')
                # Acquiring the OS lock proves a running marker is abandoned.
                state = _initial()
                _write(store, state)
                return state
    except RuntimeError:
        raise IndexBlocked('Index operation is busy; recovery did not change its budget') from None


def _target(settings):
    """Compare configuration fingerprints without persisting model credentials."""
    import hashlib
    import sqlite3
    from ..deployment import task_model
    selected = task_model(settings.database, 'embedding')
    profile = {}
    if settings.index and settings.index.is_file():
        try:
            with closing(sqlite3.connect(settings.index.resolve().as_uri() + '?mode=ro', uri=True)) as conn:
                profile = dict(conn.execute("SELECT key,value FROM settings WHERE key LIKE 'embedding_%'"))
        except sqlite3.Error:
            profile = {'invalid': True}
    return hashlib.sha256(encode([str(settings.index), settings.embedding, selected, profile]).encode()).hexdigest()


def guarded_index(function):
    @wraps(function)
    def run(settings, *args, background_poll=False, **kwargs):
        database = settings.database.resolve()
        if _active.get() == database:
            return function(settings, *args, **kwargs)
        try:
            with _lock(database):
                with Store(database) as store:
                    state = _read(store)
                    if state['status'] == 'running':
                        state.update(status='backoff', reason='interrupted_operation',
                                     retry_at=time.time() + retry_delay(state['attempts']))
                        _write(store, state)
                    if state['status'] == 'paused':
                        state.update(status='backoff', retry_at=time.time(), retry_policy='automatic')
                        _write(store, state)
                    operation = function.__module__ + '.' + function.__name__
                    target = _target(settings)
                    if state['status'] == 'backoff' and state.get('target') != target:
                        state.update(retry_at=time.time(), reason='index_configuration_changed')
                        _write(store, state)
                    if state['retry_at'] and time.time() < state['retry_at']:
                        raise IndexBlocked('Index retry backoff is active')
                    state.pop('provider_http_status', None)
                    state.update(status='running', attempts=state['attempts'] + 1,
                                 operation=operation, target=target,
                                 recovery_token=uuid4().hex, retry_at=None)
                    _write(store, state)
                token = _active.set(database)
                try:
                    result = function(settings, *args, **kwargs)
                except Exception as error:
                    from ..adapters.embedding import EmbeddingPermanentError, EmbeddingResponseError, EmbeddingSetupError, EmbeddingTransientError
                    transient = isinstance(error, EmbeddingTransientError)
                    try:
                        import httpx
                        transient = transient or isinstance(error, (httpx.TimeoutException, httpx.NetworkError))
                    except ImportError:
                        pass
                    delay = retry_delay(state['attempts'], error)
                    if not transient:
                        delay = max(21600, delay)
                    reason = 'transient_provider_error' if transient else 'index_configuration_or_contract_error'
                    if isinstance(error, EmbeddingSetupError):
                        reason = error.reason
                    elif isinstance(error, EmbeddingResponseError):
                        reason = 'embedding_invalid_response'
                    elif isinstance(error, (EmbeddingPermanentError, EmbeddingTransientError)) and getattr(error, 'status_code', None):
                        state['provider_http_status'] = error.status_code
                    state.update(status='backoff', retry_at=time.time() + delay,
                                 reason=reason, retry_policy='automatic')
                    with Store(database) as store:
                        _write(store, state)
                    # Never persist/log exception text, URLs, response bodies or inputs.
                    raise IndexBlocked('Index operation failed; ' + state['reason']) from None
                else:
                    with Store(database) as store:
                        _write(store, _initial())
                    return result
                finally:
                    _active.reset(token)
        except RuntimeError:
            raise IndexBlocked('Another index operation is active') from None
    return run
