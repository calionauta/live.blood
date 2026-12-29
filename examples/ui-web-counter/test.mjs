// Headless spike test: real wasm (ui.web + SerumUI + live) driven from Node,
// real SSE transport over a local HTTP server. No browser, no canvas.
import { readFile } from 'node:fs/promises';
import { createServer } from 'node:http';
import assert from 'node:assert/strict';
import { connect, wasmBridge, postIntent } from '../../js/live.js';

const wasmPath = new URL('./out/surface.wasm', import.meta.url);
const bytes = await readFile(wasmPath);
const mod = await WebAssembly.compile(bytes);
assert.equal(WebAssembly.Module.imports(mod).length, 0, 'wasm must be zero-import');

let memory; // refreshed whenever linear memory grows
const inst = await WebAssembly.instantiate(mod, {});
const e = inst.exports;
e.__wasm_call_ctors?.();
const mem = () => e.memory.buffer;

const handle = e.open_surface(420, 260, false);
assert.ok(handle, 'open_surface returns a handle');

const HEADER_WORDS = 32;
let headerPtr = e.blood_alloc(HEADER_WORDS * 4, 16) >>> 0;
let textPtr = e.blood_alloc(8192, 16) >>> 0;
let now = 1_000_000_000n;

function step(kind = 1, mods = 0, a = 0, b = 0) {
  now += 16_666_667n;
  const ok = e.step_surface(handle, now, kind, mods, a, b, headerPtr, HEADER_WORDS);
  assert.equal(ok, 1, 'step_surface accepted the frame');
  const n = e.read_surface_text(handle, textPtr, 8192) >>> 0;
  return new TextDecoder().decode(new Uint8Array(mem(), textPtr, Math.min(n, 8192)));
}

const bridge = wasmBridge(e, handle);

function feed(name, data) {
  return bridge.feed(name, data);
}

const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

// --- S1/S3: snapshot patch reaches the SerumUI-drawn model ------------------
feed('live-patch', JSON.stringify({ count: 42, label: 'clicks' }));
const text1 = step();
assert.match(text1, /42/, 'number_ticker renders the patched count');
assert.match(text1, /Increment/, 'SerumUI button renders its label');

// --- S4: key event -> reducer -> intent outbox -> export ---------------------
step(7, 0, 105, 0); // EV_KEY a=105 ('i')
const intent = bridge.takeIntent();
assert.equal(intent, '{"inc":1}', 'take_intent drains the queued intent');
assert.equal(bridge.takeIntent(), '', 'outbox is empty after drain');
assert.match(step(), /43/, 'the local click incremented the drawn model');

// --- S2: real SSE relay + reconnect + intents over HTTP ----------------------
let connects = 0;
let posted = [];
let snapshot = { count: 7, label: 'from-server' };
const streams = new Set();
const broadcast = () => {
  for (const s of streams) s.write(`event: live-patch\ndata: ${JSON.stringify(snapshot)}\n\n`);
};
const server = createServer((req, res) => {
  if (req.url === '/live') {
    connects += 1;
    res.writeHead(200, { 'content-type': 'text/event-stream', 'cache-control': 'no-cache' });
    res.write(`id: ${connects}\nevent: live-patch\ndata: ${JSON.stringify(snapshot)}\n\n`);
    if (connects === 1) res.end(); // force the client to reconnect
    else { streams.add(res); req.on('close', () => streams.delete(res)); }
    return;
  }
  if (req.url === '/intent' && req.method === 'POST') {
    let body = '';
    req.on('data', (c) => (body += c));
    req.on('end', () => {
      posted.push(JSON.parse(body));
      snapshot = { count: snapshot.count + 1, label: 'after-intent' };
      res.writeHead(204).end();
      broadcast();
    });
    return;
  }
  res.writeHead(404).end();
});
await new Promise((r) => server.listen(0, '127.0.0.1', r));
const base = `http://127.0.0.1:${server.address().port}`;

// reconnect test: the first connection ends after one event, the client must reconnect
const ctl = new AbortController();
const statuses = [];
let fed = 0;
const done = connect({
  url: `${base}/live`,
  signal: ctl.signal,
  retryMs: 30,
  onEvent(ev) {
    assert.equal(feed(ev.event, ev.data) > 0, true);
    fed += 1;
  },
  onStatus: (s) => statuses.push(s.state),
});
const deadline = Date.now() + 3000;
while (fed < 2 && Date.now() < deadline) await sleep(10);
assert.equal(fed, 2, 'client received the snapshot again after reconnecting');
assert.match(step(), /from-server/, 'server snapshot reached the drawn model');

// intent path: local keypress -> take_intent -> POST -> server broadcasts -> SSE -> feed
step(7, 0, 105, 0);
const queued = bridge.takeIntent();
assert.equal(queued, '{"inc":1}');
assert.equal(await postIntent(`${base}/intent`, queued), true);
const deadline2 = Date.now() + 3000;
while (fed < 3 && Date.now() < deadline2) await sleep(10);
assert.equal(fed, 3, 'client received the post-intent snapshot');
assert.deepEqual(posted, [{ inc: 1 }]);
assert.match(step(), /after-intent/, 'intent round-trip reached the drawn model');
ctl.abort();
await done;
await new Promise((r) => server.close(r));

// --- S5: the same SerumUI client consumes a datastar-patch-signals endpoint --
const dsServer = createServer((req, res) => {
  res.writeHead(200, { 'content-type': 'text/event-stream', 'cache-control': 'no-cache' });
  res.write('event: datastar-patch-signals\ndata: signals {"count":99,"label":"via-datastar"}\n\n');
});
await new Promise((r) => dsServer.listen(0, '127.0.0.1', r));
const dsCtl = new AbortController();
let dsFed = 0;
const dsDone = connect({
  url: `http://127.0.0.1:${dsServer.address().port}/live`,
  signal: dsCtl.signal,
  onEvent(ev) {
    assert.equal(feed(ev.event, ev.data) > 0, true);
    dsFed += 1;
  },
});
const dsDeadline = Date.now() + 2000;
while (dsFed < 1 && Date.now() < dsDeadline) await sleep(10);
assert.equal(dsFed, 1);
assert.match(step(), /via-datastar/, 'datastar-patch-signals snapshot reached the SerumUI model');
dsCtl.abort();
await dsDone;
dsServer.closeAllConnections?.();
await new Promise((r) => dsServer.close(r));

// --- perf/leak smoke: many patches on one instance ---------------------------
const before = e.memory.buffer.byteLength;
for (let i = 0; i < 2000; i++) feed('live-patch', JSON.stringify({ count: i, label: 'x' }));
const after = e.memory.buffer.byteLength;
step();
assert.equal(after, before, 'linear memory did not grow across 2000 patches');
bridge.close();

console.log(JSON.stringify({
  wasmBytes: bytes.byteLength,
  imports: 0,
  fed,
  memoryStable: before === after,
  statuses,
  ok: true,
}, null, 2));
