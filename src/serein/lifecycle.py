"""One lifecycle for enabled jobs in HTTP and stdio MCP hosts."""
import asyncio
import logging
import time
from contextlib import asynccontextmanager


async def supervise(name, factory):
    """Keep each background service alive independently until host shutdown."""
    failures = 0
    while True:
        started = time.monotonic()
        try:
            await factory()
            logging.getLogger(__name__).warning('Background service exited; restarting: %s', name)
        except asyncio.CancelledError:
            raise
        except Exception:
            logging.getLogger(__name__).exception('Background service failed; restarting: %s', name)
        failures = 1 if time.monotonic() - started >= 300 else failures + 1
        await asyncio.sleep(min(300, 5 * 2 ** min(failures - 1, 6)))


@asynccontextmanager
async def lifespan(application):
    tasks=[]
    try:
        tasks=[asyncio.create_task(supervise(name, factory),name=name)
               for name,factory in application.contributions.jobs.items()]
        if application.settings.writable:
            from .core.event_expiry import run as run_expiry
            tasks.append(asyncio.create_task(supervise('event-pending-expiry', lambda: run_expiry(application.settings)), name='event-pending-expiry'))
            from .model_jobs import run
            tasks.append(asyncio.create_task(supervise('configured-model-tasks', lambda: run(application)),name='configured-model-tasks'))
            from .work_tasks import run as run_work
            tasks.append(asyncio.create_task(supervise('requested-work', lambda: run_work(application.settings)),name='requested-work'))
        yield
    finally:
        for task in tasks:
            task.cancel()
        if tasks:
            await asyncio.gather(*tasks,return_exceptions=True)
        from .recall.lifecycle import close_monitors
        close_monitors(application.settings.database)
        from .recall.typed_surface import clear_vector_rows
        clear_vector_rows()


async def index_job(settings):
    from .recall.worker import IndexWorker
    worker=IndexWorker(settings)
    worker.thread.start()
    try:
        while worker.thread.is_alive():
            await asyncio.sleep(5)
    finally:
        worker.stop.set()
        await asyncio.to_thread(worker.thread.join,45)
