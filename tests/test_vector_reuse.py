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
        other=tmp_path/'replacement';build(other,'[1,0]');other.replace(path)
        assert list(read('v1')[0][2])==[1,0]
        assert read('v2')==[]
    finally:
        t._ROW_STATE['db'].close();t._ROW_STATE.clear()


def test_literal_shortcuts_match_original():
    from serein.recall.germany.memory_recall.observed_entities import _term_pattern, _term_spans
    for term in ['小熊','熊','测试a','a.1','A','新词','a+b','测试Ａ','ß','中英A']:
        for text in ['小熊小熊','测试A','测试a','中英a','xA.1 a.1','a+b','sSß','']:
            for n in [1,8]:
                assert _term_spans(text,term,limit=n)==[m.span() for m in _term_pattern(term).finditer(text)][:n]
