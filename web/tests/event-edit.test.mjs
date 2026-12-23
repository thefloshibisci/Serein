import { test } from 'node:test';
import assert from 'node:assert/strict';
import { mkdtemp, readFile, writeFile, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { pathToFileURL, fileURLToPath } from 'node:url';
import { build } from 'esbuild';
import { JSDOM } from 'jsdom';

test('Event editor preserves drafts on conflict and keeps the version that editing began with', async () => {
  const dom = new JSDOM('<div id="root"></div>', { url: 'https://synthetic.invalid' });
  const previous = new Map();
  for (const key of ['window', 'document', 'navigator', 'HTMLElement', 'HTMLInputElement', 'HTMLTextAreaElement', 'Event', 'CustomEvent', 'Node']) {
    previous.set(key, Object.getOwnPropertyDescriptor(globalThis, key));
    Object.defineProperty(globalThis, key, { value: dom.window[key], configurable: true });
  }
  const nativeFetch = globalThis.fetch, nativeChannel = globalThis.MessageChannel;
  const channels = [];
  globalThis.MessageChannel = class extends nativeChannel {
    constructor() { super(); channels.push(this); }
  };
  globalThis.IS_REACT_ACT_ENVIRONMENT = true;
  const item = { item_id: 'event_fixture', item_type: 'event', title: 'Title', body: 'Original body',
    status: 'active', updated_at: 'version-1', recallable: true, source_refs: [], favorite_revision: 0 };
  let canonical = structuredClone(item), reject = false, number = 1;
  const requests = [], accepted = [];
  const reply = (value, status = 200) => ({ ok: status < 400, status, json: async () => structuredClone(value) });
  globalThis.fetch = async (url, options = {}) => {
    if (url === '/__serein/settings') return reply({ features: {}, identity: { user_name: 'User', ai_name: 'AI' } });
    assert.equal(url, '/__serein/memory/revise-fact-event');
    const body = JSON.parse(options.body); requests.push(body);
    if (reject || body.expectedUpdatedAt !== canonical.updated_at) {
      reject = false;
      return reply({ status: 'conflict', message: '这条记录已在别处修改，本次未保存。当前输入已保留。' }, 409);
    }
    canonical = { ...canonical, ...Object.fromEntries(['title', 'body', 'recallable'].filter(key => key in body).map(key => [key, body[key]])), updated_at: `version-${++number}` };
    return reply({ status: 'updated', item: canonical });
  };
  const directory = await mkdtemp(join(tmpdir(), 'serein-event-edit-'));
  let app, root;
  try {
    const resolveDir = fileURLToPath(new URL('..', import.meta.url));
    const source = await readFile(join(resolveDir, 'src/pages/MemoryPage.jsx'), 'utf8');
    // Bundle the real private detail component with React and its renderer.
    const harness = await build({ stdin: { contents: source + `
      import React, {act} from 'react'; import {createRoot} from 'react-dom/client';
      export {act}; let currentRoot;
      export function render(item, onRevised) {
        currentRoot ??= createRoot(document.getElementById('root'));
        currentRoot.render(<FactEventDetail item={item} onRevised={onRevised}
          onClose={()=>{}} onStatusChanged={()=>{}} onDeleted={()=>{}} onFavoriteChanged={()=>{}}/>);
        return currentRoot;
      }
    `, resolveDir: join(resolveDir, 'src/pages'), loader: 'jsx' },
      jsx: 'automatic', bundle: true, platform: 'node', format: 'esm', write: false,
      loader: { '.css': 'empty' }, define: { 'process.env.NODE_ENV': '"development"', 'import.meta.env.BASE_URL': '"/"' } });
    const path = join(directory, 'harness.mjs'); await writeFile(path, harness.outputFiles[0].text);
    app = await import(pathToFileURL(path));
    let displayed = structuredClone(item);
    const revised = (oldId, value) => {
      accepted.push({ oldId, value }); displayed = value; app.render(displayed, revised);
    };
    const render = value => app.act(async () => { displayed = value; root = app.render(displayed, revised); });
    const button = text => [...document.querySelectorAll('button')].find(node => node.textContent.trim() === text);
    const click = text => app.act(async () => { const node = button(text); assert(node); assert(!node.disabled); node.click(); });
    const change = (node, value) => app.act(async () => {
      Object.getOwnPropertyDescriptor(Object.getPrototypeOf(node), 'value').set.call(node, value);
      node.dispatchEvent(new Event(node.tagName === 'SELECT' ? 'change' : 'input', { bubbles: true }));
    });
    const title = () => document.querySelector('.scene-editor__title');
    const body = () => document.querySelector('textarea');
    await render(displayed);
    await click('编辑正文');
    await change(body(), 'My unsaved draft');
    reject = true;
    await click('保存修订');
    assert.equal(body().value, 'My unsaved draft');
    assert.equal(title().value, 'Title');
    assert.match(document.querySelector('[role=alert]').textContent, /已在别处修改/);
    assert.equal(accepted.length, 0);
    assert.equal(requests.at(-1).expectedUpdatedAt, 'version-1');

    // A detail refresh can complete after the user starts typing. Its version
    // must not make an older draft eligible to overwrite that refreshed item.
    canonical = { ...canonical, title: 'Other window title', updated_at: 'remote-version' };
    await render(canonical);
    assert.equal(title().value, 'Title');
    assert.equal(body().value, 'My unsaved draft');
    await click('保存修订');
    assert.equal(requests.at(-1).expectedUpdatedAt, 'version-1');
    assert.equal(accepted.length, 0);
    assert.equal(canonical.title, 'Other window title');

    await click('取消');
    await click('编辑正文');
    assert.equal(title().value, 'Other window title');
    assert.equal(body().value, 'Original body');
    await change(title(), 'Other window title!');
    await click('保存修订');
    assert.equal(requests.at(-1).expectedUpdatedAt, 'remote-version');
    assert.equal(accepted.length, 1);
    assert.equal(document.querySelector('textarea'), null);
    assert.equal(canonical.title, 'Other window title!');

    await click('编辑正文');
    assert.equal(title().value, canonical.title);
    assert.equal(body().value, canonical.body);
    await change(body(), 'Second edit');
    const beforeToggle = canonical.updated_at;
    await change(document.querySelector('select'), 'false');
    assert.equal(requests.at(-1).expectedUpdatedAt, beforeToggle);
    assert.equal(body().value, 'Second edit');
    const afterToggle = canonical.updated_at;
    await click('保存修订');
    assert.equal(requests.at(-1).expectedUpdatedAt, afterToggle);
    assert.equal(canonical.body, 'Second edit');
    assert.equal(canonical.recallable, false);
    assert.equal(accepted.length, 3);

    // Missing version data cannot silently downgrade an editor save.
    await render({ ...canonical, updated_at: undefined });
    await click('编辑正文');
    await change(body(), 'Keep this input');
    const beforeMissing = requests.length;
    await click('保存修订');
    assert.equal(requests.length, beforeMissing);
    assert.equal(body().value, 'Keep this input');
    assert.match(document.querySelector('[role=alert]').textContent, /版本信息暂未读到/);
  } finally {
    if (root) await app.act(async () => root.unmount());
    dom.window.close();
    for (const channel of channels) { channel.port1.close(); channel.port2.close(); }
    globalThis.fetch = nativeFetch; globalThis.MessageChannel = nativeChannel;
    delete globalThis.IS_REACT_ACT_ENVIRONMENT;
    for (const [key, descriptor] of previous) {
      if (descriptor) Object.defineProperty(globalThis, key, descriptor);
      else delete globalThis[key];
    }
    await rm(directory, { recursive: true, force: true });
  }
});
