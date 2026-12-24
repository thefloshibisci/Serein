import asyncio,json
import pytest
from test_public_features import settings,ingest,synthetic_runner
from serein.extensions import pipeline as p
from serein.core.store import Store

@pytest.mark.parametrize('damage',['none','changed','absent','settled','missing_proof','revoked'])
def test_repair_after_validation(settings,damage):
    db=settings.database
    ingest(settings);p.initialize(db)
    batch=p.new_batch(db,True);data=json.loads(batch['input_json']);key=data['routing_messages'][0]['id']
    with Store(db) as store:
        for m in data['routing_messages']:
            store.conn.execute('INSERT INTO pipeline_routes VALUES (?,?)',(m['id'],'not-json'))
    async def forbidden(*args):pytest.fail('corrupt routing reached model')
    assert asyncio.run(p.advance(db,include_recent=True,runner=forbidden))['status']=='needs_repair'
    with Store(db) as store:
        if damage=='changed':store.conn.execute("UPDATE raw_events SET text='changed' WHERE id=?",(key,))
        if damage=='absent':store.conn.execute('DELETE FROM raw_events WHERE id=?',(key,))
        if damage=='settled':store.conn.execute("INSERT INTO raw_processing(raw_id,operation_id,outcome) VALUES (?,'other','settled')",(key,))
        if damage=='missing_proof':store.conn.execute("UPDATE pipeline_batches SET result_json='{}' WHERE id=?",(batch['id'],))
        if damage=='revoked':store.conn.execute("UPDATE raw_events SET metadata_json='{\"discarded\":true}' WHERE id=?",(key,))
    result=p._recover_bad_cache(db)
    if damage in ('none','missing_proof'):
        assert result['status']=='rebuilt'
        assert p._recover_bad_cache(db) is None
        assert asyncio.run(p.advance(db,include_recent=True,runner=synthetic_runner))['events']>=1
    else:
        assert result is None
        with Store(db) as store:
            held=store.conn.execute('SELECT status,result_json FROM pipeline_batches WHERE id=?',(batch['id'],)).fetchone()
            assert held['status']=='waiting_materials'
            assert json.loads(held['result_json'])['next_retry_at']
            assert store.conn.execute('SELECT count(*) FROM pipeline_batches').fetchone()[0]==1
            assert store.conn.execute('SELECT count(*) FROM raw_processing').fetchone()[0]==int(damage=='settled')
        hold,=p.scope_holds(db)
        assert hold['batch_id']==batch['id'] and hold['next_retry_at']


def test_split_producer_replans_only_with_proof(settings,monkeypatch):
    from test_pipeline_route_history import freeze,history
    from serein.extensions import pipeline_recovery as r
    db=settings.database
    ingest(settings)
    batch,data=freeze(settings)
    first=history(settings,data,key='route:first')
    history(settings,data,key='route:second')
    with Store(db) as store:r.record_routes(store.conn,'route:first',first['assignments'][:1])
    frames=r._frames
    def split(db,row):
        from copy import deepcopy
        for frame in frames(db,row):
            item=deepcopy(frame)
            if row['id']=='route:first':item['assignments'][-1]['routing_role']='context'
            yield item
    monkeypatch.setattr(r,'_frames',split)
    with pytest.raises(p.OverlapRecoveryError) as failure:p.cached_route_result(db,data)
    p.mark_needs_repair(db,batch,failure.value)
    assert p._recover_bad_cache(db)['status']=='rebuilt'
    assert p._recover_bad_cache(db) is None
