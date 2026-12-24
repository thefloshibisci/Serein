"""Synthetic checks: one successful dream per day, with durable retry timing."""
import asyncio
from datetime import datetime, timedelta
from unittest.mock import AsyncMock

import httpx
import pytest

from serein.compat.dreams import Dreams
from serein.compat.germany.dream_engine import DreamEngine
from test_live_clients import live


def ready(settings):
    engine=Dreams(settings)
    engine.client=object()
    engine.enabled=engine.auto_enabled=True
    engine.daily_probability=1
    materials=[{'id':'synthetic','content':'Synthetic material','metadata':{}}]*5
    engine.select_materials=AsyncMock(return_value=materials)
    engine._payload_for=lambda *args: {'synthetic': True}
    engine._call_dream_model=AsyncMock(return_value='Synthetic dream text.')
    return engine


@pytest.mark.parametrize('failure',['request','cancelled','save'])
def test_failed_dream_retries_after_backoff_without_duplicate_generation(live,failure,monkeypatch):
    from serein import background_retry
    from types import SimpleNamespace
    clock = [1000.]
    monkeypatch.setattr(background_retry,'time', SimpleNamespace(time=lambda:clock[0]))
    settings,_=live
    engine=ready(settings)
    stamp=datetime(2026,9,14,4,tzinfo=engine.tz)
    error=asyncio.CancelledError if failure=='cancelled' else ValueError
    if failure=='save':
        def failed_save(*args): raise ValueError('Synthetic save failure')
        engine._finish_draft=failed_save
    else:
        engine._call_dream_model.side_effect=error('Synthetic request failure')
    with pytest.raises(error): asyncio.run(engine.generate(None,now=stamp))
    assert engine._call_dream_model.await_count==1
    restarted=ready(settings)
    if failure=='save':
        result=asyncio.run(restarted.run_due(None,now=stamp))
        assert result['status']=='created'
        assert restarted._call_dream_model.await_count==0
    else:
        result=asyncio.run(restarted.generate(None,now=stamp))
        assert result['status']=='retry_wait'
        assert restarted._call_dream_model.await_count==0
        clock[0]=result['next_attempt_at']+1
        assert asyncio.run(restarted.run_due(None,now=stamp))['status']=='created'
        assert restarted._call_dream_model.await_count==1
    assert asyncio.run(restarted.generate(None,now=stamp+timedelta(hours=1)))['status']=='exists'
    assert asyncio.run(ready(settings).generate(None,now=stamp+timedelta(days=1)))['status']=='created'


def test_competing_dream_workers_cannot_issue_two_requests(live):
    settings,_=live
    first,second=ready(settings),ready(settings)
    stamp=datetime(2026,9,14,4,tzinfo=first.tz)
    async def run():
        entered,released=asyncio.Event(),asyncio.Event()
        async def materials(*args):
            entered.set()
            await released.wait()
            return [{'id':'synthetic','content':'Synthetic material','metadata':{}}]*5
        first.select_materials=materials
        task=asyncio.create_task(first.generate(None,now=stamp))
        try:
            await asyncio.wait_for(entered.wait(),5)
            other=await asyncio.wait_for(second.generate(None,now=stamp),5)
            assert other.get('reason')=='dream_in_progress'
        finally:
            released.set()
            result=await task
        assert result['status']=='created'
    asyncio.run(run())
    assert first._call_dream_model.await_count+second._call_dream_model.await_count==1


def test_dream_sdk_does_not_retry_http_errors(monkeypatch):
    import openai
    for name in ('SEREIN_DREAM','OMBRE_DREAM'):
        for suffix in ('ENABLED','API_KEY','MODEL','BASE_URL'):
            monkeypatch.delenv(name+'_'+suffix,raising=False)
    requests=[]
    def response(request):
        requests.append(request)
        return httpx.Response(503,json={'error':{'message':'Synthetic unavailable'}})
    original=openai.AsyncOpenAI
    monkeypatch.setattr(openai,'AsyncOpenAI',lambda **kwargs: original(
        **kwargs,http_client=httpx.AsyncClient(transport=httpx.MockTransport(response))))
    engine=DreamEngine({'dream':{'enabled':True,'api_key':'synthetic',
        'base_url':'https://synthetic.invalid/v1','model':'synthetic'}})
    engine._dream_prompt=lambda:'Synthetic prompt'
    async def run():
        try:
            with pytest.raises(openai.APIStatusError): await engine._call_dream_model({})
        finally: await engine.client.close()
    asyncio.run(run())
    assert len(requests)==1
