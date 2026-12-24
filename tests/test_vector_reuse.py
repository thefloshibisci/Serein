import os
import sqlite3
import pytest
from serein.recall import typed_surface as t

@pytest.mark.parametrize('journal',['delete','wal'])
def test_reuse_and_invalidate(tmp_path,journal):
    path=tmp_path/'index.sqlite'
    writer=sqlite3.connect(path)
    writer.execute('pragma journal_mode='+journal)
    writer.execute('create table vectors (id text,embedding text)')
    writer.execute("insert into vectors values ('0','[0,1]')")
    writer.commit()
    reader=sqlite3.connect(path.as_uri()+'?mode=ro',uri=True)
    reader.row_factory=sqlite3.Row
    stamps=dict.fromkeys(map(str,range(101)), 'v1')
    def get():return t._vector_rows(reader,stamps,False)
    try:
        a=get();assert get() is a
        writer.execute("update vectors set embedding='[1,0]'");writer.commit()
        b=get();assert b is not a and list(b[0][0][1])==[1,0]
        stamps.pop('0');assert get()==([],[])
        stamps['0']='v2';assert len(get()[0])==1
        writer.execute('delete from vectors');writer.commit();assert get()==([],[])
    finally:
        reader.close();writer.close();t._ROW_STATE['db'].close();t._ROW_STATE.clear()


def test_score_boundary():
    for x in [0.12345,-0.12345,0.55555,0.12344999999999999,0.888888]:
        assert t._score([1.],t.array('d',[x]))==round(t._dot([1.],[x]),4)


def test_swap_and_passage_stamp(tmp_path):
    path=tmp_path/'index.sqlite'
    def build(p,x):
        db=sqlite3.connect(p)
        db.executescript('create table vectors(id text, embedding text); create table passages(document_id text, stamp text, ordinal int, start_offset int, end_offset int, text text, embedding text);')
        db.execute("insert into passages values('0','v1',1,0,1,'x',?)",(x,))
        db.commit();db.close()
    def read(stamp):
        db=sqlite3.connect(path.as_uri()+'?mode=ro',uri=True);db.row_factory=sqlite3.Row
        try:return t._vector_rows(db,dict.fromkeys(map(str,range(101)),stamp),True)[1]
        finally:db.close()
    try:
        build(path,'[0,1]');assert list(read('v1')[0][2])==[0,1]
        other=tmp_path/'replacement';build(other,'[1,0]')
        previous=t._ROW_STATE['identity']
        if os.name=='nt':
            # Windows requires the SQLite monitor to release its file handle.
            # Keep the old identity and cached rows to exercise swap detection.
            t._ROW_STATE['db'].close()
        other.replace(path)
        assert list(read('v1')[0][2])==[1,0]
        assert t._ROW_STATE['identity']!=previous
        assert read('v2')==[]
    finally:
        t.clear_vector_rows()


def test_literal_shortcuts_match_original():
    from serein.recall.germany.memory_recall.observed_entities import _term_pattern, _term_spans
    for term in ['小熊','熊','测试a','a.1','A','新词','a+b','测试Ａ','ß','中英A']:
        for text in ['小熊小熊','测试A','测试a','中英a','xA.1 a.1','a+b','sSß','']:
            for n in [1,8]:
                assert _term_spans(text,term,limit=n)==[m.span() for m in _term_pattern(term).finditer(text)][:n]


from contextlib import closing
from types import SimpleNamespace
from serein.recall import vector_epochs as epochs, warmup
from serein.recall.index import APPLICATION_ID


@pytest.fixture(params=['delete','wal'])
def tracked(tmp_path,request):
    path=tmp_path/'live.sqlite'
    with closing(sqlite3.connect(path)) as db:
        db.row_factory=sqlite3.Row
        db.executescript(f"""pragma application_id={APPLICATION_ID}; pragma user_version=1;
            pragma journal_mode={request.param};
            create table settings(key text primary key,value text);
            insert into settings values('build_counts','{{}}'),('embedding_dimension','2');
            create table documents(id text primary key,kind text,stamp text);
            create table vectors(id text primary key,embedding text,dimension integer);
            create table passages(document_id text,ordinal integer,stamp text,start_offset int,end_offset int,text text,embedding text,primary key(document_id,ordinal));""")
        stamps=dict.fromkeys(map(str,range(123)),'v1')
        with db:
            db.executemany("insert into documents values(?,'scene','v1')",[(k,) for k in stamps])
            db.execute("insert into vectors select id,'[1,0]',2 from documents")
            db.execute("insert into passages select id,1,stamp,0,2,'AB','[0,1]' from documents")
        assert epochs.install(path) and epochs.install(path)
        token=t._hook_clock.set({})
        def fetch(count,mode='incremental',parts=True,ids=None):
            active=stamps if ids is None else ids
            rows=t._vector_rows(db,active,parts)
            assert rows==t._read_vectors(db,active,parts)
            assert t._hook_clock.get()==dict(owners_read=count,vector_mode=mode)
            return rows
        try:
            fetch(len(stamps),'full')
            yield path,db,stamps,fetch
        finally:
            t._hook_clock.reset(token)
            t.clear_vector_rows()


def test_exact_incremental_and_same_stamp_backfills(tracked):
    path,db,stamps,fetch=tracked
    fetch(0,'hit')
    db.execute("update vectors set embedding='[0,1]' where id='2'");db.commit()
    fetch(1)
    for value in (None,'[1,0]','bad','[0,1]'):
        db.execute("update passages set embedding=? where document_id='2'",(value,));db.commit()
        fetch(1)
    db.execute("update passages set text='XY' where document_id='10'");db.commit()
    fetch(1)
    db.execute("insert or replace into vectors values('5','[0,1]',2)");db.commit()
    fetch(1)
    with db:
        db.execute("delete from vectors where id='6'")
        db.execute("delete from passages where document_id='6'")
        db.execute("delete from documents where id='6'")
    stamps.pop('6');fetch(0)
    with db:
        db.execute("insert into documents values('6','scene','v1')")
        db.execute("insert or ignore into vectors values('6','[0,1]',2)")
    stamps['6']='v1';fetch(1)
    with db:
        db.execute("update documents set stamp='v2' where id='5'")
        db.execute("update vectors set embedding='[1,0]' where id='5'")
    stamps['5']='v2';fetch(1)
    fetch(0,'hit',ids={k:v for k,v in stamps.items() if k!='6'})
    fetch(0,'hit')
    fetch(len(stamps),'full',False)
    fetch(len(stamps),'full')


def test_unverified_history_never_reuses_rows(tracked):
    path,db,stamps,fetch=tracked
    with db:db.execute("update settings set value='9' where key='embedding_dimension'")
    fetch(len(stamps),'full')
    with db:
        db.execute('drop trigger serein_vector_epochs_v1_vectors_update')
        db.execute("update vectors set embedding='[0,1]' where id='0'")
    fetch(len(stamps),'full')
    assert not epochs.install(path)
    db.execute("update vectors set embedding='[1,0]' where id='0'");db.commit()
    fetch(len(stamps),'full')
    db.execute('BEGIN')
    try:fetch(len(stamps),'direct')
    finally:db.rollback()


def test_restore_and_concurrent_write(tracked,monkeypatch):
    path,db,stamps,fetch=tracked
    with closing(sqlite3.connect(':memory:')) as copy:
        db.backup(copy)
        db.execute("update vectors set embedding='[0,1]' where id='0'");db.commit()
        fetch(1)
        copy.backup(db)
        assert t._vector_rows(db,stamps,True)==t._read_vectors(db,stamps,True)
    db.execute("update vectors set embedding='[0,1]' where id='2'");db.commit()
    if db.execute('pragma journal_mode').fetchone()[0]=='wal':
        orig=t._read_vectors
        def race(reader,changed,parts):
            db.execute("update vectors set embedding='[0,1]' where id='4'");db.commit()
            return orig(reader,changed,parts)
        with monkeypatch.context() as m:
            m.setattr(t,'_read_vectors',race)
            t._vector_rows(db,stamps,True)
            assert t._hook_clock.get()['vector_mode']=='uncached'
        fetch(2)
    else:fetch(1)


def test_worker_refresh_primes_only_dirty_payloads(tracked,monkeypatch):
    from serein import configured_models
    path,db,stamps,fetch=tracked
    main=path.with_name('main.sqlite')
    with closing(sqlite3.connect(main)) as canonical,canonical:
        canonical.execute('create table documents(id,kind,lifecycle,manual_surface)')
        canonical.executemany("insert into documents values(?,'scene','active',1)",[(k,) for k in stamps])
    settings=SimpleNamespace(writable=True,index=path,database=main,recall={'passages_enabled':True},embedding={'test':True})
    monkeypatch.setattr(configured_models,'effective_settings',lambda s:s)
    monkeypatch.setattr(warmup,'effective_settings',lambda s:s)
    db.execute("update passages set embedding='[1,0]' where document_id='7'");db.commit()
    original=t._read_vectors
    calls=[]
    def count(reader,changed,parts):
        calls.append(list(changed))
        return original(reader,changed,parts)
    with monkeypatch.context() as m:
        m.setattr(t,'_read_vectors',count)
        assert warmup.after_update(settings)=={'vector_mode':'incremental','owners_read':1}
        t._vector_rows(db,stamps,True)
        assert calls==[['7']]
    fetch(0,'hit')
    settings.writable=False
    assert not epochs.setup(settings)


def test_passages_over_decode_lru_still_have_generation_hits(tracked):
    path,db,stamps,fetch=tracked
    with db:
        db.executemany("INSERT INTO passages SELECT id,?,stamp,0,2,'AB','[1,0]' FROM documents",
                       [(i,) for i in range(2, 35)])
    full=fetch(len(stamps),'full')
    assert len(full[1])>4096
    assert fetch(0,'hit') is full
    with db:
        db.execute("UPDATE passages SET embedding='[0,1]' WHERE document_id='7' AND ordinal=12")
    fetch(1)
    subset={k:v for k,v in stamps.items() if k!='8'}
    assert all(row[0]!='8' for group in fetch(0,'hit',ids=subset) for row in group)
    assert sum(map(len,fetch(0,'hit')))==sum(map(len,full))


def test_large_owner_only_misses_its_own_payload(tracked,monkeypatch):
    path,db,stamps,fetch=tracked
    monkeypatch.setattr(t,'_ROW_CACHE_BYTES',512*1024)
    with db:
        db.execute("UPDATE passages SET text=? WHERE document_id='0'",('X'*600000,))
    fetch(1)
    assert '0' not in t._ROW_STATE['stamps']
    rows=fetch(1)
    assert len(rows[0])==len(rows[1])==len(stamps)
    assert len(rows[1][0][1]['text'])==600000
    with db:
        db.execute("UPDATE passages SET text='edit' WHERE document_id='3'")
    fetch(2)
    with db:
        db.execute("DELETE FROM passages WHERE document_id='0'")
    fetch(1)
    fetch(0,'hit')


def test_startup_warms_existing_large_generation(tracked,monkeypatch):
    import json
    path,db,stamps,fetch=tracked
    main=path.with_name('main.sqlite')
    profile={'provider_host':'fixture.invalid','model':'fixture'}
    routing=path.with_name('routing.json')
    routing.write_text(json.dumps({'format':'serein-query-routes-v1','dimension':2,
        'generation':'test','policy':{},'profile':profile,'routes':[{}],'boundaries':[]}))
    with closing(sqlite3.connect(main)) as canonical,canonical:
        canonical.execute('create table documents(id,kind,lifecycle,manual_surface)')
        canonical.executemany("insert into documents values(?,'scene','active',1)",[(k,) for k in stamps])
    with db:
        db.execute("INSERT INTO settings VALUES ('embedding_profile',?)",(json.dumps(profile),))
        db.executemany("INSERT INTO passages SELECT id,?,stamp,0,2,'AB','[1,0]' FROM documents",
                       [(i,) for i in range(2, 35)])
        db.execute("UPDATE vectors SET embedding='invalid' WHERE id='1'")
    settings=SimpleNamespace(index=path,database=main,reranker={'test':True},
        recall={'passages_enabled':True,'routing_file':routing},embedding={'endpoint':'https://fixture.invalid'})
    monkeypatch.setattr(warmup,'effective_settings',lambda s:s)
    monkeypatch.setattr(t,'_document_payloads',lambda *args: ())
    with closing(sqlite3.connect(main)) as canonical:
        canonical.execute('CREATE TABLE evidence_bindings(document_id,source_id,active)')
    t.clear_vector_rows()
    receipt=warmup.prepare(settings)
    assert receipt['status']=='warmed' and receipt['invalid_vectors']==1
    assert receipt['vectors']==len(stamps)*35-1
    fetch(0,'hit')


def test_legacy_index_partial_hit_reloads_after_write(tmp_path,monkeypatch):
    path=tmp_path/'legacy.db'
    stamps=dict.fromkeys(map(str,range(120)),'v1')
    monkeypatch.setattr(t,'_ROW_CACHE_BYTES',8192)
    with closing(sqlite3.connect(path)) as db:
        db.row_factory=sqlite3.Row
        with db:
            db.execute('CREATE TABLE vectors(id TEXT PRIMARY KEY, embedding TEXT)')
            db.executemany("INSERT INTO vectors VALUES (?,'[1,0]')",[(k,) for k in stamps])
        try:
            t._vector_rows(db,stamps,False)
            retained=t._ROW_STATE['stamps']
            assert 0 < len(retained) < len(stamps)
            assert t._vector_rows(db,stamps,False)==t._read_vectors(db,stamps,False)
            with db:
                db.execute("UPDATE vectors SET embedding='[0,1]' WHERE id=?",(next(iter(retained)),))
            assert t._vector_rows(db,stamps,False)==t._read_vectors(db,stamps,False)
        finally:
            t.clear_vector_rows()


def test_production_size_vectors_share_decoded_arrays_and_fit_warmup(tmp_path):
    # Repeating the immutable payload keeps this regression test lightweight.
    vector=t._decode_vector('[1'+',0'*4095+']')
    stamps=dict.fromkeys(map(str,range(2663)),'stamp')
    whole=[(key,vector) for key in stamps]
    parts=[(str(i//4),dict(ordinal=i%4,start_offset=0,end_offset=240,text='文'*240),vector)
           for i in range(2132)]
    rows=(whole,parts)
    retained,kept=t._cache_payload(rows,stamps)
    assert kept==stamps and retained is rows
    assert retained[1][-1][-1] is t._decode_vector('[1'+',0'*4095+']')
    with closing(sqlite3.connect(':memory:')) as db:
        db.execute('CREATE TABLE passages(document_id TEXT)')
        db.executemany("INSERT INTO passages VALUES (?)",[(k,) for k,_,_ in parts])
        assert warmup._warm_stamps(db,stamps,True,4096,float('inf'))==stamps


def test_borrowing_preserves_cache_and_falls_back_when_busy(tracked):
    path,db,stamps,fetch=tracked
    subset={'0':'v1','1':'stale','2':'v1','missing':'v1'}
    originals=fetch(0,'hit')
    for passages in (True,False):
        warm,whole,parts=t.borrowed_vector_rows(db,subset,passages)
        assert warm=={'0':'v1','2':'v1'}
        assert (whole,parts)==t._read_vectors(db,warm,passages)
        assert whole[0] is originals[0][0]
        assert fetch(0,'hit') is originals
    with t._ROW_LOCK:
        assert t.borrowed_vector_rows(db,stamps,True)==({},[],[])
    db.execute('BEGIN')
    try:
        assert t.borrowed_vector_rows(db,stamps,True)==({},[],[])
    finally:
        db.rollback()
    with db:
        db.execute("UPDATE vectors SET embedding='[0,1]' WHERE id='0'")
    assert t.borrowed_vector_rows(db,stamps,True)==({},[],[])
    fetch(1)
    assert t.borrowed_vector_rows(db,stamps,True)[1][0][1]==t.array('d',[0,1])


def test_warmup_deadline_interrupts_a_large_vector_scan_without_harming_reads(tracked,monkeypatch):
    path,db,stamps,fetch=tracked
    t.clear_vector_rows()
    decoded=[]
    original=t._decode_vector
    def decode(raw):
        decoded.append(True)
        return original(raw)
    monkeypatch.setattr(t, '_decode_vector', decode)
    monkeypatch.setattr(warmup.time,'monotonic',lambda:len(decoded))
    with pytest.raises(warmup._DeadlineReached):
        warmup._warm_rows(db,stamps,True,5)
    assert len(decoded)==5 and not db.in_transaction
    fetch(len(stamps),'full')
    fetch(0,'hit')


def test_native_scores_match_reference_across_queries_and_rounding(monkeypatch):
    import random
    import math
    rng = random.Random(32011)
    query = [rng.uniform(-1, 1) for _ in range(4096)]
    norm = math.hypot(*query)
    query = [x / norm for x in query]
    vectors = [t.array('d', (rng.uniform(-.02, .02) for _ in query)) for _ in range(28)]
    vectors.extend([t.array('d', query), t.array('d', [-v for v in query])])
    reference = [round(t._dot(query, vector), 4) for vector in vectors]
    score = t._scorer(query)
    assert [score(v) for v in vectors] == reference
    assert [score(v) for v in reversed(vectors)] == reference[::-1]
    edge = t._scorer([1.] + [0.] * 4095)
    for v in (.12345, -.12345, .00005, .12344999999999999, .88885):
        assert edge(t.array('d', [v] + [0.] * 4095)) == round(v, 4)
    monkeypatch.setattr(t, '_np', None)
    portable = t._scorer(query)
    assert [portable(v) for v in vectors] == reference


def test_reuse_document_work_only_for_exact_content():
    args = ('a', 'event', 1, 'original', 'body')
    first = t._document_view(*args, '{"atomic_question":"first"}')
    assert t._document_view(*args, '{"atomic_question":"first"}') is first
    changed = t._document_view(*args, '{"atomic_question":"changed"}')
    assert changed[0] != first[0] and changed[3] != first[3]
    assert changed[1]['atomic_question'] == 'changed'
    assert t._document_view(*args[:-1], 'different', '{}')[2] == 'different'
    assert t._document_view('s','scene',1,'title','main\n## comment\nprivate', '{}')[2] == 'main'
