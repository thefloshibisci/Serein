// Local synthetic fixture shared by the paged Memory DOM checks.
import assert from 'node:assert/strict';
import { mkdtemp, writeFile, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { pathToFileURL, fileURLToPath } from 'node:url';
import { build, stop } from 'esbuild';
import { JSDOM } from 'jsdom';

export const gate = () => {
  let release;
  const promise = new Promise(resolve => { release = resolve; });
  return { promise, release };
};
export const scene = (id, title, extra = {}) => ({
  source_id: id, title, date: '2026-11-08', content: `Synthetic body ${id}`, author: 'Fixture',
  memory_time: '2026-11-08T10:00:00+08:00', memory_time_basis: 'created', recorded_at: '2026-11-08T10:00:00+08:00',
  status: '可浮现', storage_status: 'active', type: 'scene', active: true, scene_status: 'active',
  status_consistent: true, updated_at: 'version-1', scene_cues: ['fixture'], annotations: [], ...extra,
});
export const event = (id, title, extra = {}) => ({
  item_id: id, item_type: 'event', title, body: `Synthetic body ${id}`, status: 'active',
  updated_at: 'version-1', recallable: true, local_date: '2026-11-08', local_end_date: '2026-11-08',
  local_start_time: '10:00', local_end_time: '11:00', source_refs: [], ...extra,
});

export async function memoryHarness(run) {
  const dom = new JSDOM('<div id="root"></div>', { url: 'https://synthetic.invalid', pretendToBeVisual: true });
  const previous = new Map();
  for (const key of ['window', 'document', 'navigator', 'HTMLElement', 'HTMLInputElement', 'HTMLTextAreaElement', 'Event', 'CustomEvent', 'Node']) {
    previous.set(key, Object.getOwnPropertyDescriptor(globalThis, key));
    Object.defineProperty(globalThis, key, { value: dom.window[key], configurable: true });
  }
  HTMLElement.prototype.scrollTo = () => {};
  HTMLElement.prototype.scrollIntoView = () => {};
  globalThis.IS_REACT_ACT_ENVIRONMENT = true;
  window.localStorage.setItem('serein.personal.imported.v1', '1');
  const nativeFetch = globalThis.fetch, nativeChannel = globalThis.MessageChannel, channels = [];
  globalThis.MessageChannel = class extends nativeChannel {
    constructor() { super(); channels.push(this); }
  };
  const fixture = { scenes: [], events: [], requests: [], fail: false, delay: null, saves: [] };
  const reply = (value, status = 200) => ({ ok: status < 400, status, json: async () => structuredClone(value) });
  globalThis.fetch = window.fetch = async (input, options = {}) => {
    const path = String(input), body = options.body ? JSON.parse(options.body) : {};
    fixture.requests.push({ path, body, signal: options.signal });
    if (path === '/__serein/settings') return reply({ identity: { user_name: 'User', ai_name: 'Fixture' }, features: {}, tagging: { domains: [] } });
    if (path.startsWith('/__serein/personal')) return reply({ items: [], has_more: false });
    if (path === '/__serein/live/memory-page') {
      let rows = body.kind === 'event' ? fixture.events : fixture.scenes;
      if (body.detailId) {
        return reply({ items: fixture.events.filter(row => row.item_id === body.detailId).map(row => ({ ...row,
          source_refs: [{ source_system: 'synthetic', session_id: 'one', message_id: '1', role: 'user', content: 'Exact synthetic original' }] })) });
      }
      if (body.query) rows = rows.filter(row => body.query.toLowerCase().trim().split(/\s+/u)
        .every(term => `${row.title} ${row.body || row.content}`.toLowerCase().includes(term)));
      if (body.kind === 'event') rows = rows.filter(row => row.status === (body.view === 'archived' ? 'archived' : 'active'));
      const page = body.page || 1, count = rows.length;
      const result = { status: 'ok', page, limit: 50, count, counts: { all: count }, edges: [],
        [body.kind === 'event' ? 'items' : 'scenes']: structuredClone(rows.slice((page - 1) * 50, page * 50)) };
      const failed = fixture.fail;
      const delay = fixture.delay?.(body);
      if (delay) await delay;
      return failed ? reply({ message: 'Synthetic outage' }, 503) : reply(result);
    }
    if (path === '/__serein/memory/scene-evidence') return reply({ evidence_refs: [] });
    if (path === '/__serein/memory/read-scene') {
      const item = fixture.scenes.find(row => row.source_id === body.sceneId);
      return reply({ content: item.content, metadata: { updated_at: item.updated_at, scene_cues: item.scene_cues } });
    }
    if (path === '/__serein/memory/edit-scene') {
      fixture.saves.push(body);
      const item = fixture.scenes.find(row => row.source_id === body.sceneId);
      assert.equal(body.expectedUpdatedAt, item.updated_at);
      Object.assign(item, { date: body.date, memory_time: body.date, memory_time_basis: 'date',
        title: body.title, content: body.content, updated_at: 'version-2' });
      fixture.scenes.sort((a, b) => b.date.localeCompare(a.date));
      return reply({ status: 'updated', updated_at: item.updated_at });
    }
    throw new Error(`Unexpected synthetic request ${path}`);
  };
  const directory = await mkdtemp(join(tmpdir(), 'serein-memory-page-dom-'));
  let app, root;
  try {
    const result = await build({ stdin: { contents: `import React,{act} from 'react';import {createRoot} from 'react-dom/client';import {MemoryPage} from './src/pages/MemoryPage.jsx';export {act};export function mount(){const root=createRoot(document.getElementById('root'));root.render(<MemoryPage/>);return root;}`,
      resolveDir: fileURLToPath(new URL('..', import.meta.url)), loader: 'jsx' }, jsx: 'automatic', bundle: true,
      platform: 'node', format: 'esm', write: false, loader: { '.css': 'empty' },
      define: { 'process.env.NODE_ENV': '"development"', 'import.meta.env.BASE_URL': '"/"' } });
    const path = join(directory, 'bundle.mjs'); await writeFile(path, result.outputFiles[0].text);
    app = await import(pathToFileURL(path));
    const settle = async (action, delay = 40) => { await app.act(async () => { action?.(); await new Promise(resolve => setTimeout(resolve, delay)); }); };
    const button = (text, within = document) => [...within.querySelectorAll('button')].find(node => node.textContent.trim() === text || node.getAttribute('aria-label') === text);
    const click = async node => { assert(node, 'Control exists'); assert(!node.disabled, 'Control enabled'); await settle(() => node.click()); };
    const value = async (node, text, delay = 240) => {
      assert(node, 'Input exists');
      await settle(() => {
        Object.getOwnPropertyDescriptor(Object.getPrototypeOf(node), 'value').set.call(node, text);
        node.dispatchEvent(new Event('input', { bubbles: true }));
      }, delay);
      await settle();
    };
    const entries = () => [...document.querySelectorAll('.scene-entry')];
    const titles = () => entries().map(node => node.querySelector('strong').textContent);
    await run({ fixture, settle, button, click, value, entries, titles,
      mount: () => settle(() => { root = app.mount(); }),
      unmount: () => settle(() => { root.unmount(); root = null; }) });
  } finally {
    if (root) await app.act(async () => root.unmount());
    dom.window.close();
    for (const channel of channels) { channel.port1.close(); channel.port2.close(); }
    globalThis.fetch = nativeFetch; globalThis.MessageChannel = nativeChannel;
    delete globalThis.IS_REACT_ACT_ENVIRONMENT;
    for (const [key, descriptor] of previous) {
      if (descriptor) Object.defineProperty(globalThis, key, descriptor); else delete globalThis[key];
    }
    stop();
    await rm(directory, { recursive: true, force: true });
  }
}
