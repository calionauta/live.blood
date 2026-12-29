import test from 'node:test';
import assert from 'node:assert/strict';
import { createServer } from 'node:http';
import { connect, createSseParser } from './live.js';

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
