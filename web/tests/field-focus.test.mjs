import {test} from 'node:test';
import assert from 'node:assert/strict';
import {readFileSync} from 'node:fs';
import {JSDOM} from 'jsdom';
import postcss from 'postcss';

const rings = [];
for (const file of ['styles.css','components/original-archive.css']) {
  const css = readFileSync(new URL('../src/'+file,import.meta.url),'utf8');
  postcss.parse(css).walkRules(rule=>{
    const outline=rule.nodes.find(d=>d.prop==='outline');
    if (outline && !/^(?:0|none|unset)\b/.test(outline.value)) rings.push(...rule.selectors);
  });
}
// Test authored selectors, not jsdom's implementation of browser focus heuristics.
function fixture(markup) {
  const d=new JSDOM(markup).window.document;
  const field=d.querySelector('input,textarea,select');
  field.setAttribute('data-keyboard','');
  for(let el=field;el;el=el.parentElement)el.setAttribute('data-within','');
  return {d,field,ring:el=>rings.some(s=>el.matches(s.replaceAll(':focus-visible','[data-keyboard]').replaceAll(':focus-within','[data-within]')))};
}
for(const [caption,control] of [['你的名字','<input type="text">'],['上游名称','<input required>'],['API Base URL','<input type="url">'],['API Key','<input type="password">'],['相遇日期','<input type="date">'],['数字','<input type="number">'],['选项','<select></select>'],['描述','<textarea></textarea>']]){
  test('focus belongs to the control: '+caption,()=>{
    const {field,ring}=fixture(`<div id="serein-settings"><label class="settings-field"><span>${caption}</span>${control}</label></div>`);
    assert.ok(ring(field));assert.ok(!ring(field.closest('label')));
  });
}
for(const [label,markup] of [['archive','<div id="serein-settings"><div class="original-archive"><div class="original-archive__filters"><label><input></label></div></div></div>'],['global search','<label class="memory-search"><input type="search"></label>'],['switch','<div id="serein-settings"><label class="settings-toggle"><input type="checkbox" role="switch"></label></div>'],['range','<div id="serein-settings"><label class="cover-fade"><input type="range"></label></div>']]){
  test('no extra label outline: '+label,()=>{const {field,ring}=fixture(markup);assert.ok(!ring(field.closest('label')));assert.ok(ring(field));});
}
for(const cls of ['avatar__edit','settings-upload','import-upload','narrative-editor__material-upload']){
  test('proxy ring for hidden input: '+cls,()=>{const {field,ring}=fixture(`<div id="serein-settings"><div class="conversation-import"><label class="${cls}"><input type="file"></label></div></div>`);assert.ok(ring(field.closest('label')));});
}
test('focus can still reach the custom evidence check',()=>{
  const {d,ring}=fixture('<div class="scene-evidence-picker__list"><label><input type="checkbox"><span class="scene-evidence-picker__check"></span></label></div>');assert.ok(ring(d.querySelector('span')));
});
