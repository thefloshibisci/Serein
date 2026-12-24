import pytest
from serein.recall import lifecycle as l

@pytest.mark.parametrize('failures',[1,2,3])
def test_only_retry_invalidated_snapshot(monkeypatch,failures):
    calls=[]
    def check(s):
        calls.append(s)
        if len(calls)<=failures:raise l.ConcurrentMemoryChange('changed')
        return 'ok'
    monkeypatch.setattr(l,'reconcile_deleted',check)
    if failures==3:
        with pytest.raises(l.ConcurrentMemoryChange):l.check_before_recall(None)
    else:assert l.check_before_recall(None)=='ok'
    assert len(calls)==min(failures+1,3)

@pytest.mark.parametrize('error,deadline',[(ValueError('restore required'),None),(l.ConcurrentMemoryChange('busy'),0)])
def test_stop(monkeypatch,error,deadline):
    calls=[]
    def check(s):
        calls.append(s);raise error
    monkeypatch.setattr(l,'reconcile_deleted',check)
    with pytest.raises(type(error)):l.check_before_recall(None,deadline)
    assert len(calls)==1

from test_index_lifecycle import runtime
import sqlite3
from contextlib import closing

@pytest.mark.parametrize('kind',['upload','observation','progress','new_document','delete'])
def test_interleaved_commit(runtime, monkeypatch, kind):
    settings,client,_,event,scene=runtime
    l.close_monitors(settings.database)
    with closing(sqlite3.connect(settings.database)) as db:
        db.execute('pragma journal_mode=wal')
        db.execute('create table unrelated_test (kind text)')
    old=l.confirmed_deleted
    count=[]
    def inject(store):
        result=old(store)
        if not count:
            count.append(1)
            with closing(sqlite3.connect(settings.database)) as other,other:
                if kind=='upload':
                    from serein.compat.raw_archive import raw_archive
                    raw_archive(settings).ingest([dict(source_event_id='race-1',session_id='fixture',role='user',text='Synthetic hello',created_at='2026-01-01T00:00:00Z')],source='test')
                elif kind=='delete':other.execute("update documents set lifecycle='deleted' where id=?",(event,))
                elif kind=='new_document':other.execute("insert into documents select 'new-test',kind,revision,lifecycle,manual_surface,created_at,updated_at from documents where id=?",(event,))
                else:other.execute('insert into unrelated_test values (?)',(kind,))
        return result
    monkeypatch.setattr(l,'confirmed_deleted',inject)
    if kind=='delete':
        with pytest.raises(ValueError,match='Memory changed'):l.reconcile_deleted(settings)
        assert l.check_before_recall(settings)['removed']==1
    else:assert l.reconcile_deleted(settings)['checked']
    assert count


def test_reconcile_with_long_index_reader(runtime):
    settings, _, _, event, _ = runtime
    with closing(sqlite3.connect(settings.database)) as db, db:
        db.execute("UPDATE documents SET lifecycle='deleted' WHERE id=?", (event,))
    assert l.reconcile_deleted(settings)['removed'] == 1
    l.close_monitors(settings.database)

    with closing(sqlite3.connect(settings.index)) as scan:
        assert scan.execute('PRAGMA journal_mode=delete').fetchone()[0] == 'delete'
        scan.execute('BEGIN')
        scan.execute('SELECT count(*) FROM documents').fetchone()
        # A new process sees the existing tombstone, but has nothing to write.
        assert l.check_before_recall(settings) == {'removed': 0, 'checked': True}
