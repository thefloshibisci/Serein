// Demand-driven pages replaced the cached auto-refresh view.
import assert from 'node:assert/strict';
import { memoryHarness, scene, event, gate } from './memory-page-harness.mjs';

await memoryHarness(async ({ fixture, mount, unmount, settle, button, click, value, entries, titles }) => {
  fixture.scenes = [scene('one', 'Scene one')];
  fixture.events = Array.from({ length: 51 }, (_, i) => event(`event_${i}`, `Event ${i}`));
  const initial = gate(); fixture.delay = () => initial.promise;
  window.localStorage.setItem('serein.memory.fact-events.v2', JSON.stringify({ event: [event('cached', 'Stale cache')] }));
  await mount();
  assert.equal(entries().length, 0);
  fixture.delay = null; await settle(initial.release);
  assert.deepEqual(titles(), ['Scene one']);
  await click(button('事件', document.querySelector('.memory-type-switch')));
  assert.equal(entries().length, 50);
  const calls = fixture.requests.length;
  await settle(() => { window.dispatchEvent(new Event('focus')); document.dispatchEvent(new Event('visibilitychange')); });
  assert.equal(fixture.requests.length, calls, 'Window focus and visibility do not trigger removed full-cache refreshes');
  assert.equal(button('刷新事件列表'), undefined);

  await click(entries()[0].querySelector('button'));
  assert.match(document.querySelector('.fact-event-detail').textContent, /Exact synthetic original/);
  await click(button('编辑正文', document.querySelector('.fact-event-detail')));
  await value(document.querySelector('.fact-event-detail textarea'), 'Unsaved text');
  await settle(() => window.dispatchEvent(new Event('focus')));
  assert.equal(document.querySelector('.fact-event-detail textarea').value, 'Unsaved text');
  await click(button('取消', document.querySelector('.fact-event-detail')));
  await click(button('关闭详情'));

  const slow = gate(); fixture.delay = body => body.kind === 'event' && body.page === 2 ? slow.promise : null;
  await click(button('下一页'));
  const stale = fixture.requests.at(-1);
  await click(button('Scene', document.querySelector('.memory-type-switch')));
  assert(stale.signal.aborted, 'Changing kind aborts the obsolete page request');
  fixture.delay = null; await settle(slow.release);
  assert.deepEqual(titles(), ['Scene one'], 'A late Event reply cannot replace the Scene page');

  await click(button('事件', document.querySelector('.memory-type-switch')));
  const searchGate = gate(); fixture.delay = body => body.query === 'Event 1' ? searchGate.promise : null;
  await value(document.querySelector('input[type=search]'), 'Event 1');
  const oldSearch = fixture.requests.at(-1);
  await value(document.querySelector('input[type=search]'), 'Event 2');
  assert(oldSearch.signal.aborted);
  assert(titles().every(title => title.includes('Event') && title.includes('2')) && titles().length > 0);
  fixture.delay = null; await settle(searchGate.release);
  assert(titles().every(title => title.includes('Event') && title.includes('2')), 'A late search cannot replace the active query');
  await click(button('清空搜索'));

  fixture.fail = true;
  await click(button('下一页'));
  assert.match(document.querySelector('.memory-empty[role=alert]').textContent, /暂时没有读到/);
  fixture.fail = false;
  await click(button('重新读取'));
  assert.deepEqual(titles(), ['Event 50'], 'Retry retains the requested page');
  assert(button('下一页').disabled);
  assert.match(document.querySelector('.memory-pager').textContent, /2 \/ 2/);

  const pending = gate(); fixture.delay = () => pending.promise;
  await click(button('上一页'));
  const leaving = fixture.requests.at(-1);
  await unmount(); assert(leaving.signal.aborted);
  fixture.delay = null; await settle(pending.release);
  assert.equal(document.querySelectorAll('.scene-entry').length, 0);
  assert(!fixture.requests.some(row => row.path === '/__serein/live/fact-events'));
  console.log('PASS paged Memory demand-only reads, retained editor input, request cancellation, query races, retry and unmount');
});
