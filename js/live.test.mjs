import test from 'node:test';
import assert from 'node:assert/strict';
import { createServer } from 'node:http';
import { connect, createSseParser, wasmBridge, drainIntent, postIntent, INTENT_TOO_SMALL, MAX_INTENT_BYTES } from './live.js';

const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

test('SSE parser: fields, multi-line data, comments, CRLF, id/retry', () => {
  const got = [];
  const feed = createSseParser((ev) => got.push(ev));
  feed(': keepalive\r\n\r\n');
  feed('event: live-patch\r\nid: 7\r\ndata: {"a":1}\r\n\r\n');
  feed('event: datastar-patch-signals\ndata: signals {\ndata: }\n\n');
  feed('retry: 250\nevent: x\ndata:no-space\n\n');
  assert.deepEqual(got[0], { event: 'live-patch', data: '{"a":1}', id: '7' });
  assert.deepEqual(got[1], { event: 'datastar-patch-signals', data: 'signals {\n}', id: '7' });
  assert.deepEqual(got[2], { event: 'x', data: 'no-space', id: '7' });
});

test('SSE parser: chunk split mid-event and leftover buffered', () => {
  const got = [];
  const feed = createSseParser((ev) => got.push(ev));
  feed('event: a\ndata: {"x"');
  assert.equal(got.length, 0);
  feed(':2}\n\n');
  assert.equal(got.length, 1);
  assert.equal(got[0].data, '{"x":2}');
});

test('connect: streams events and reconnects after the response ends', async () => {
  let n = 0;
  const server = createServer((req, res) => {
    n += 1;
    res.writeHead(200, { 'content-type': 'text/event-stream' });
    res.write(`id: ${n}\nevent: live-patch\ndata: ${JSON.stringify({ count: n })}\n\n`);
    if (n === 1) res.end();
  });
  await new Promise((r) => server.listen(0, '127.0.0.1', r));
  const ctl = new AbortController();
  const events = [];
  const statuses = [];
  const done = connect({
    url: `http://127.0.0.1:${server.address().port}/live`,
    signal: ctl.signal,
    retryMs: 20,
    onEvent: (ev) => events.push(ev),
    onStatus: (s) => statuses.push(s.state),
  });
  const deadline = Date.now() + 2000;
  while (events.length < 2 && Date.now() < deadline) await sleep(10);
  ctl.abort();
  await done;
  server.closeAllConnections?.();
  await new Promise((r) => server.close(r));
  assert.equal(events.length, 2);
  assert.equal(events[1].id, '2');
  assert.ok(statuses.includes('reconnect'));
  assert.ok(statuses.indexOf('open') < statuses.lastIndexOf('open'));
});

test('connect: HTTP error retries and aborts cleanly', async () => {
  let hits = 0;
  const server = createServer((req, res) => {
    hits += 1;
    res.writeHead(503).end();
  });
  await new Promise((r) => server.listen(0, '127.0.0.1', r));
  const ctl = new AbortController();
  const statuses = [];
  const done = connect({
    url: `http://127.0.0.1:${server.address().port}/live`,
    signal: ctl.signal,
    retryMs: 20,
    onEvent: () => assert.fail('no event expected'),
    onStatus: (s) => statuses.push(s.state),
  });
  await sleep(120);
  ctl.abort();
  await done;
  server.closeAllConnections?.();
  await new Promise((r) => server.close(r));
  assert.ok(hits >= 2, 'client retried after 503');
  assert.equal(statuses.at(-1), 'closed');
});

function sseServer(handler) {
  const server = createServer(handler);
  return new Promise((resolve) => server.listen(0, '127.0.0.1', () => resolve(server)));
}

test('connect: a throwing onEvent callback rejects, does not reconnect, and releases the stream', async () => {
  let hits = 0;
  let closedResolve;
  const closed = new Promise((r) => (closedResolve = r));
  const server = await sseServer((req, res) => {
    hits += 1;
    res.writeHead(200, { 'content-type': 'text/event-stream' });
    res.write('event: live-patch\ndata: {}\n\n'); // stays open
    res.on('close', () => closedResolve(true));
  });
  const ctl = new AbortController();
  const boom = new Error('boom');
  await assert.rejects(
    connect({
      url: `http://127.0.0.1:${server.address().port}/live`,
      signal: ctl.signal,
      retryMs: 10,
      onEvent: () => { throw boom; },
    }),
    (err) => err === boom,
  );
  assert.equal(hits, 1, 'no reconnect after a callback bug');
  assert.equal(await Promise.race([closed, sleep(500).then(() => false)]), true, 'client released the stream');
  ctl.abort();
  server.closeAllConnections?.();
  await new Promise((r) => server.close(r));
});

test('connect: a non-SSE 200 response is fatal and cancels the body', async () => {
  let hits = 0;
  let closedResolve;
  const closed = new Promise((r) => (closedResolve = r));
  const server = await sseServer((req, res) => {
    hits += 1;
    res.writeHead(200, { 'content-type': 'text/html; charset=utf-8' });
    res.write('<html>login</html>'); // stays open to prove the client cancels
    res.on('close', () => closedResolve(true));
  });
  const ctl = new AbortController();
  const statuses = [];
  await assert.rejects(
    connect({
      url: `http://127.0.0.1:${server.address().port}/live`,
      signal: ctl.signal,
      retryMs: 10,
      onEvent: () => {},
      onStatus: (s) => statuses.push(s.state),
    }),
    /text\/event-stream/,
  );
  assert.equal(hits, 1, 'did not retry a misconfigured endpoint');
  assert.ok(statuses.includes('fatal'));
  assert.equal(await Promise.race([closed, sleep(500).then(() => false)]), true, 'client cancelled the non-SSE body');
  ctl.abort();
  server.closeAllConnections?.();
  await new Promise((r) => server.close(r));
});

test('wasmBridge: reuses scratch memory, grows on INTENT_TOO_SMALL, reads intents', () => {
  const memory = new WebAssembly.Memory({ initial: 1 });
  let next = 1024;
  let allocs = 0;
  let feed = null;
  let intent = '';
  const exports = {
    memory,
    blood_alloc(n) { allocs += 1; const p = next; next += (n + 15) & ~15; return p; },
    blood_free() {},
    live_feed(handle, np, nl, dp, dl) {
      const u8 = new Uint8Array(memory.buffer);
      const name = new TextDecoder().decode(u8.slice(np, np + nl));
      const data = new TextDecoder().decode(u8.slice(dp, dp + dl));
      feed = { handle, name, data };
      return 1;
    },
    live_take_intent(handle, ptr, cap) {
      const bytes = new TextEncoder().encode(intent);
      if (bytes.length > cap) return INTENT_TOO_SMALL;
      new Uint8Array(memory.buffer).set(bytes, ptr);
      return bytes.length;
    },
  };
  const bridge = wasmBridge(exports, 9n);
  assert.equal(bridge.feed('live-patch', '{"n":1}'), 1);
  const firstAllocs = allocs;
  bridge.feed('live-patch', '{"n":2}');
  assert.equal(allocs, firstAllocs, 'scratch buffer reused across feeds');
  assert.deepEqual(feed, { handle: 9n, name: 'live-patch', data: '{"n":2}' });

  assert.equal(bridge.takeIntent(), '', 'empty intent');
  intent = 'x'.repeat(20000);
  const got = bridge.takeIntent(64);
  assert.equal(got.length, 20000, 'grew the out buffer on INTENT_TOO_SMALL');
  bridge.close();
});

test('wasmBridge: intent cap is exactly MAX_INTENT_BYTES; failed grow keeps buffers valid', () => {
  const memory = new WebAssembly.Memory({ initial: 80 });
  let next = 1024;
  let allocs = 0;
  let failAlloc = false;
  let maxAlloc = 0;
  let intent = '';
  const liveAllocs = new Set();
  const exports = {
    memory,
    blood_alloc(n) {
      if (failAlloc) return 0;
      allocs += 1;
      const p = next;
      next += (n + 15) & ~15;
      maxAlloc = Math.max(maxAlloc, n);
      liveAllocs.add(`${p}:${n}`);
      return p;
    },
    blood_free(p, n) {
      assert.ok(liveAllocs.delete(`${p}:${n}`), `free of live pointer ${p}:${n}`);
    },
    live_feed() { return 1; },
    live_take_intent(handle, ptr, cap) {
      const bytes = new TextEncoder().encode(intent);
      if (bytes.length > cap) return INTENT_TOO_SMALL;
      new Uint8Array(memory.buffer).set(bytes, ptr);
      return bytes.length;
    },
  };
  const bridge = wasmBridge(exports, 1n);
  intent = 'a'.repeat(MAX_INTENT_BYTES);
  assert.equal(bridge.takeIntent(4096).length, MAX_INTENT_BYTES);
  assert.equal(maxAlloc, MAX_INTENT_BYTES, 'allocations end exactly at the cap');
  intent = 'a'.repeat(MAX_INTENT_BYTES + 1);
  assert.throws(() => bridge.takeIntent(4096), /exceeds/);
  assert.throws(() => bridge.takeIntent(4 * MAX_INTENT_BYTES), /exceeds/, 'maxBytes is clamped to the cap');
  assert.equal(maxAlloc, MAX_INTENT_BYTES, 'never allocates above the cap');

  bridge.feed('a', 'b');
  const allocsBefore = allocs;
  failAlloc = true;
  assert.throws(() => bridge.feed('x', 'y'.repeat(1000)), /alloc failed/);
  failAlloc = false;
  bridge.feed('a', 'c');
  assert.equal(allocs, allocsBefore, 'reused the still-valid buffer after the failed grow');
  bridge.close();
  assert.equal(liveAllocs.size, 0, 'every buffer freed exactly once');
});

test('drainIntent: posts queued intent, surfaces failed POSTs, empty queue is ""', async () => {
  const seen = [];
  let status = 204;
  const server = await sseServer((req, res) => {
    let body = '';
    req.on('data', (c) => (body += c));
    req.on('end', () => {
      seen.push({ method: req.method, body: JSON.parse(body) });
      res.writeHead(status).end();
    });
  });
  const url = `http://127.0.0.1:${server.address().port}/intent`;
  let queued = '';
  const bridge = { takeIntent: () => { const q = queued; queued = ''; return q; } };
  assert.equal(await drainIntent(bridge, url), '', 'nothing queued');
  queued = '{"inc":1}';
  assert.equal(await drainIntent(bridge, url), '{"inc":1}');
  assert.deepEqual(seen, [{ method: 'POST', body: { inc: 1 } }]);
  status = 503;
  queued = '{"inc":2}';
  await assert.rejects(
    drainIntent(bridge, url),
    (err) => err.status === 503 && err.intent === '{"inc":2}',
  );
  assert.deepEqual(seen[1], { method: 'POST', body: { inc: 2 } });
  await new Promise((r) => server.close(r));
});

test('connect: retry delays are clamped to maxRetryMs from the first retry', async () => {
  const server = await sseServer((req, res) => { res.writeHead(503).end(); });
  const ctl = new AbortController();
  const delays = [];
  const done = connect({
    url: `http://127.0.0.1:${server.address().port}/live`,
    signal: ctl.signal,
    retryMs: 1000,
    maxRetryMs: 40,
    onEvent: () => {},
    onStatus: (s) => { if (s.state === 'error') delays.push(s.retryMs); },
  });
  await sleep(150);
  ctl.abort();
  await done;
  server.closeAllConnections?.();
  await new Promise((r) => server.close(r));
  assert.ok(delays.length >= 2, `expected >=2 retries, got ${delays.length}`);
  assert.ok(delays.every((d) => d >= 0 && d <= 40), `all reported delays <= maxRetryMs: ${delays}`);
});

test('wasmBridge: Blood 0.0.27+ trap retires instance and skips blood_free in finally', () => {
  for (const mode of ['feed', 'takeIntent']) {
    const memory = new WebAssembly.Memory({ initial: 1 });
    let instanceRetired = false;
    let allocCallsAfterTrap = 0;
    let freeCallsAfterTrap = 0;
    const origTrap = new WebAssembly.RuntimeError(`${mode} trap`);
    let next = 1024;
    const exports = {
      memory,
      blood_alloc(n) {
        if (instanceRetired) {
          allocCallsAfterTrap += 1;
          throw new WebAssembly.RuntimeError('retired alloc');
        }
        const p = next;
        next += (n + 15) & ~15;
        return p;
      },
      blood_free() {
        if (instanceRetired) {
          freeCallsAfterTrap += 1;
          throw new WebAssembly.RuntimeError('retired free');
        }
      },
      live_feed() {
        if (mode === 'feed') {
          instanceRetired = true;
          throw origTrap;
        }
        return 1;
      },
      live_take_intent() {
        if (mode === 'takeIntent') {
          instanceRetired = true;
          throw origTrap;
        }
        return 0;
      },
    };
    const bridge = wasmBridge(exports, 1n);
    assert.equal(bridge.isRetired(), false);
    assert.throws(() => {
      try {
        if (mode === 'feed') bridge.feed('live-patch', '{"n":1}');
        else bridge.takeIntent();
      } finally {
        bridge.close();
      }
    }, (err) => err === origTrap);
    assert.equal(bridge.isRetired(), true, `${mode}: bridge marked retired`);
    assert.equal(freeCallsAfterTrap, 0, `${mode}: close() must not call blood_free after trap`);
    assert.throws(() => bridge.feed('live-patch', '{"n":2}'), /retired after trap/);
    assert.throws(() => bridge.takeIntent(), /retired after trap/);
    assert.equal(allocCallsAfterTrap, 0, `${mode}: retired bridge must not re-enter blood_alloc`);
    bridge.close();
    assert.equal(freeCallsAfterTrap, 0, `${mode}: repeated close() stays safe`);
  }
});

test('wasmBridge: encodeInto handles multi-byte UTF-8 and empty strings without extra allocs', () => {
  const memory = new WebAssembly.Memory({ initial: 1 });
  let next = 1024;
  let allocs = 0;
  let last = null;
  const exports = {
    memory,
    blood_alloc(n) { allocs += 1; const p = next; next += (n + 15) & ~15; return p; },
    blood_free() {},
    live_feed(handle, np, nl, dp, dl) {
      const u8 = new Uint8Array(memory.buffer);
      const name = new TextDecoder().decode(u8.slice(np, np + nl));
      const data = new TextDecoder().decode(u8.slice(dp, dp + dl));
      last = { name, nl, data, dl };
      return 1;
    },
    live_take_intent() { return 0; },
  };
  const bridge = wasmBridge(exports, 3n);
  const payload = JSON.stringify({ label: 'ação 🚀 café' });
  assert.equal(bridge.feed('datastar-patch-signals', payload), 1);
  const afterWarmup = allocs;
  assert.deepEqual(last, {
    name: 'datastar-patch-signals',
    nl: Buffer.byteLength('datastar-patch-signals', 'utf8'),
    data: payload,
    dl: Buffer.byteLength(payload, 'utf8'),
  });
  assert.equal(bridge.feed('', ''), 1);
  assert.deepEqual(last, { name: '', nl: 0, data: '', dl: 0 });
  assert.equal(bridge.feed('live-patch', '{"n":42}'), 1);
  assert.equal(allocs, afterWarmup, 'no extra allocations after warmup');
  bridge.close();
});

test('wasmBridge: feed refreshes cached view after memory.grow() detaches ArrayBuffer', () => {
  const memory = new WebAssembly.Memory({ initial: 1 });
  let next = 1024;
  let grew = false;
  let last = null;
  const exports = {
    memory,
    blood_alloc(n) { const p = next; next += (n + 15) & ~15; return p; },
    blood_free() {},
    live_feed(handle, np, nl, dp, dl) {
      const u8 = new Uint8Array(memory.buffer);
      last = {
        name: new TextDecoder().decode(u8.slice(np, np + nl)),
        data: new TextDecoder().decode(u8.slice(dp, dp + dl)),
      };
      if (!grew) {
        grew = true;
        memory.grow(1);
      }
      return 1;
    },
    live_take_intent() { return 0; },
  };
  const bridge = wasmBridge(exports, 1n);
  assert.equal(bridge.feed('live-patch', '{"step":1}'), 1);
  assert.deepEqual(last, { name: 'live-patch', data: '{"step":1}' });
  assert.equal(bridge.feed('live-patch', '{"step":2,"txt":"ação"}'), 1);
  assert.deepEqual(last, { name: 'live-patch', data: '{"step":2,"txt":"ação"}' });
  bridge.close();
});

test('postIntent and drainIntent cancel response bodies on ok and error statuses', async () => {
  const cancels = [];
  const makeFetch = (status) => async () => ({
    ok: status >= 200 && status < 300,
    status,
    body: {
      async cancel() { cancels.push(status); },
    },
  });
  assert.equal(await postIntent('http://example.invalid/i', '{"a":1}', { fetchImpl: makeFetch(200) }), true);
  assert.equal(await postIntent('http://example.invalid/i', '{"a":2}', { fetchImpl: makeFetch(500) }), false);
  const bridgeOk = { takeIntent: () => '{"a":3}' };
  assert.equal(await drainIntent(bridgeOk, 'http://example.invalid/i', { fetchImpl: makeFetch(201) }), '{"a":3}');
  const bridgeErr = { takeIntent: () => '{"a":4}' };
  await assert.rejects(
    drainIntent(bridgeErr, 'http://example.invalid/i', { fetchImpl: makeFetch(503) }),
    (err) => err.status === 503 && err.intent === '{"a":4}',
  );
  assert.deepEqual(cancels, [200, 500, 201, 503]);
});

test('SSE parser: empty data line and chunk-split CRLF multiline payload', () => {
  const got = [];
  const feed = createSseParser((ev) => got.push(ev));
  feed('event: ping\ndata:\n\n');
  feed('event: datastar-patch-signals\r\ndata: signals {\r');
  feed('\ndata: signals "a": 1\r\ndata: signals }\r\n\r\n');
  assert.deepEqual(got, [
    { event: 'ping', data: '', id: '' },
    { event: 'datastar-patch-signals', data: 'signals {\nsignals "a": 1\nsignals }', id: '' },
  ]);
});

test('wasmBridge: validates memory, blood_alloc, and blood_free up front', () => {
  const base = {
    memory: new WebAssembly.Memory({ initial: 1 }),
    blood_alloc() { return 0; },
    blood_free() {},
    live_feed() { return 1; },
    live_take_intent() { return 0; },
  };
  assert.throws(() => wasmBridge({ ...base, memory: undefined }, 1n), TypeError);
  assert.throws(() => wasmBridge({ ...base, blood_alloc: undefined }, 1n), TypeError);
  assert.throws(() => wasmBridge({ ...base, blood_free: undefined }, 1n), TypeError);
});

test('SSE parser: resets state before onEvent throws so subsequent events parse cleanly', () => {
  const got = [];
  let failFirst = true;
  const feed = createSseParser((ev) => {
    if (failFirst) {
      failFirst = false;
      throw new Error('boom');
    }
    got.push(ev);
  });
  assert.throws(() => feed('event: stale\ndata: first\n\n'), /boom/);
  feed('data: second\n\n');
  assert.deepEqual(got, [{ event: 'message', data: 'second', id: '' }]);
});


