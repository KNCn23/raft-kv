// Runs the WebAssembly module without a browser: node web/test.mjs
import assert from 'node:assert/strict';
import { readFile } from 'node:fs/promises';

await import('./wasm_exec.js');
const go = new Go();
const { instance } = await WebAssembly.instantiate(await readFile(new URL('raft.wasm', import.meta.url)), go.importObject);
go.run(instance);
const demo = globalThis.raftDemo;
const state = () => JSON.parse(demo.state());

demo.reset(5, 1);
assert.equal(demo.ask('put', 'color', 'mavi ğ "<b>'), true);
demo.advance(15000);
let s = state();
assert.equal(s.request, null);
assert.ok(s.events.some(e => e.kind === 'put'));
assert.ok(s.nodes.every(n => n.data.color === 'mavi ğ "<b>'));

const old = demo.leader();
demo.crash(old);
demo.ask('put', 'color', 'red');
demo.advance(30000);
assert.notEqual(demo.leader(), old);
demo.restart(old);
demo.advance(10000);
s = state();
assert.ok(s.nodes.every(n => n.data.color === 'red'));
assert.equal(JSON.parse(demo.frame()).timers.length, 5);
console.log('ok');
process.exit(0);
