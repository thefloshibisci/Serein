// Ordering uses the current paged API. Every request stays in the fixture.
import assert from 'node:assert/strict';
import { memoryHarness, scene, event, gate } from './memory-page-harness.mjs';

await memoryHarness(async ({ fixture, mount, settle, button, click, value, entries, titles }) => {
  const ordered = [
    scene('feeling', 'Feeling after midnight', { date: '2026-11-09', memory_time: '2026-11-08T18:30:00Z', memory_time_basis: 'authored_at', memory_role: 'feel', semantic_kind: 'feel', feel_sources: [] }),
    scene('late', 'Match late', { memory_time: '2026-11-08T18:00:00+08:00' }),
    scene('early', 'Match early', { memory_time: '2026-11-08T02:00:00Z' }),
    scene('prior', 'Prior dated memory', { date: '2026-11-07', memory_time: '2026-11-07', memory_time_basis: 'date' }),
    scene('unknown', 'Unknown original time', { date: '', memory_time: '', memory_time_basis: 'unknown', recorded_at: '' }),
  ];
  fixture.scenes = ordered;
  fixture.events = [
    event('spanning', 'Latest end', { local_date: '2026-11-05', local_start_time: '23:00', local_end_date: '2026-11-10', local_end_time: '01:00' }),
    event('recent', 'Recent start', { local_date: '2026-11-09', local_start_time: '22:00', local_end_date: '2026-11-09', local_end_time: '23:00' }),
  ];
  const pending = gate(); fixture.delay = () => pending.promise;
  window.localStorage.setItem('serein.memory.scene-records.v1', JSON.stringify([{ id: 'old-cache', title: 'Old cached record' }]));
  await mount();
  assert.equal(entries().length, 0, 'Deleted cache mode cannot supply an outdated full-list projection');
  assert.equal(fixture.requests.filter(row => row.path === '/__serein/live/memory-page').length, 1);
  fixture.delay = null; await settle(pending.release);
  assert.deepEqual(titles(), ['Feeling after midnight', 'Match late', 'Match early', 'Prior dated memory', 'Unknown original time']);
  assert.match(entries()[0].querySelector('time').textContent, /2026-11-09.*02:30/);
  assert.equal(entries()[3].querySelector('time').textContent, '2026-11-07');
  assert.match(entries().at(-1).querySelector('time').textContent, /未记录/);

  await value(document.querySelector('input[type=search]'), 'Match');
  assert.deepEqual(titles(), ['Match late', 'Match early']);
  assert.equal(fixture.requests.filter(row => row.path === '/__serein/live/memory-page').at(-1).body.query, 'Match');
  await click(button('清空搜索'));
  await click(entries().find(node => node.querySelector('strong').textContent === 'Prior dated memory').querySelector('button'));
  await click(button('编辑记忆', document.querySelector('.scene-detail')));
  await value(document.querySelector('input[aria-label="记忆日期"]'), '2026-11-10');
  await click(button('保存', document.querySelector('.scene-detail')));
  assert.equal(fixture.saves.length, 1);
  assert.equal(titles()[0], 'Prior dated memory', 'A saved date reloads ordering from the server');
  assert.equal(entries()[0].querySelector('time').textContent, '2026-11-10');

  await click(button('事件', document.querySelector('.memory-type-switch')));
  assert.deepEqual(titles(), ['Latest end', 'Recent start']);
  assert.match(document.querySelector('.memory-stream__header').textContent, /结束时间.*倒序/);
  assert(!fixture.requests.some(row => row.path === '/__serein/live/memory-scenes' || row.path === '/__serein/live/fact-events'));
  console.log('PASS paged Memory ordering, midnight time, unknown dates, search, saved dates and Event end order');
});
