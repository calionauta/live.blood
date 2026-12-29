// live.js — zero-dependency SSE transport for typed live state in Blood apps.
// Works in browsers and Node 22+.
//
// Contract with a zero-import `ui.web` Wasm app:
//   live_feed(handle, namePtr, nameLen, dataPtr, dataLen) -> u32  (1 = applied, 0 = rejected)
//   live_take_intent(handle, outPtr, outCap) -> u32  (bytes written; 0 = none; 0xFFFFFFFF = too small)
//
// Reconnect policy: the server is expected to send the current full snapshot on
// every (re)connect. No Last-Event-ID replay is attempted.

export const FEED_EXPORT = 'live_feed';
export const INTENT_EXPORT = 'live_take_intent';
export const INTENT_TOO_SMALL = 0xffffffff;

const DEFAULT_RETRY_MS = 1000;
const MAX_RETRY_MS = 15000;

class CallbackError extends Error {
  constructor(cause) {
    super('live: onEvent callback threw', { cause });
    this.name = 'CallbackError';
  }
}

/** Incremental SSE parser: returns `feed(chunk)`; dispatches `{event, data, id}`. */
export function createSseParser(onEvent) {
  let buf = '';
  let event = '';
  let data = [];
  let id = '';
  return (chunk) => {
    buf += chunk;
    let start = 0;
    let idx;
    while ((idx = buf.indexOf('\n', start)) !== -1) {
      let line = buf.slice(start, idx);
      start = idx + 1;
      if (line.endsWith('\r')) line = line.slice(0, -1);
      if (line === '') {
        if (data.length) onEvent({ event: event || 'message', data: data.join('\n'), id });
        event = '';
        data = [];
        continue;
      }
      if (line.startsWith(':')) continue;
      const c = line.indexOf(':');
      const field = c === -1 ? line : line.slice(0, c);
      let value = c === -1 ? '' : line.slice(c + 1);
      if (value.startsWith(' ')) value = value.slice(1);
      if (field === 'event') event = value;
      else if (field === 'data') data.push(value);
      else if (field === 'id') id = value;
    }
    buf = buf.slice(start);
  };
}

/**
 * Connects to an SSE endpoint and dispatches each event to `onEvent`.
 * Retries transient failures with jittered backoff until `signal` aborts.
 * Fails fast (rejects) when the stream is not text/event-stream or when the
 * `onEvent` callback throws (a bug must not turn into a reconnect loop).
 */
export async function connect({
  url,
  onEvent,
  onStatus = () => {},
  signal,
  fetchImpl = fetch,
  retryMs = DEFAULT_RETRY_MS,
  maxRetryMs = MAX_RETRY_MS,
  headers = {},
}) {
  if (typeof onEvent !== 'function') throw new TypeError('live: connect needs onEvent');
  const ctl = new AbortController();
  const onAbort = () => ctl.abort();
  if (signal) {
    if (signal.aborted) return;
    signal.addEventListener('abort', onAbort, { once: true });
  }
  const sleep = (ms) => new Promise((resolve) => {
    if (ctl.signal.aborted) return resolve();
    const done = () => { clearTimeout(t); ctl.signal.removeEventListener('abort', done); resolve(); };
    const t = setTimeout(done, ms);
    ctl.signal.addEventListener('abort', done, { once: true });
  });
  let backoff = retryMs;
  try {
    while (!ctl.signal.aborted) {
      onStatus({ state: 'connecting' });
      try {
        const res = await fetchImpl(url, {
          headers: { accept: 'text/event-stream', ...headers },
          signal: ctl.signal,
        });
        if (!res.ok || !res.body) throw new Error(`live: SSE HTTP ${res.status}`);
        const ct = (res.headers.get('content-type') || '').split(';')[0].trim().toLowerCase();
        if (ct !== 'text/event-stream') {
          const err = new Error(`live: expected text/event-stream, got '${ct || 'none'}'`);
          err.fatal = true;
          throw err;
        }
        onStatus({ state: 'open' });
        backoff = retryMs;
        const read = createSseParser((ev) => {
          backoff = retryMs;
          try { onEvent(ev); } catch (err) { throw new CallbackError(err); }
        });
        const reader = res.body.getReader();
        const dec = new TextDecoder();
        for (;;) {
          const { value, done } = await reader.read();
          if (done) break;
          read(dec.decode(value, { stream: true }));
        }
        read(dec.decode());
        onStatus({ state: 'reconnect' });
      } catch (err) {
        if (err instanceof CallbackError) {
          onStatus({ state: 'fatal', error: err.cause });
          throw err.cause;
        }
        if (ctl.signal.aborted) break;
        if (err && err.fatal) {
          onStatus({ state: 'fatal', error: err });
          throw err;
        }
        onStatus({ state: 'error', error: err, retryMs: backoff });
      }
      await sleep(Math.round(backoff * (0.9 + Math.random() * 0.2)));
      backoff = Math.min(backoff * 2, maxRetryMs);
    }
  } finally {
    if (signal) signal.removeEventListener('abort', onAbort);
    onStatus({ state: 'closed' });
  }
}

/**
 * Bridge to a `ui.web` Wasm app. Reuses two scratch buffers (no per-event
 * allocation after warmup). `feed` returns the Wasm export's u32 (1 = applied,
 * 0 = rejected); `takeIntent` drains one intent JSON or returns ''.
 */
export function wasmBridge(exports, handle, { feedExport = FEED_EXPORT, intentExport = INTENT_EXPORT } = {}) {
  const feedFn = exports[feedExport];
  const takeFn = exports[intentExport];
  if (typeof feedFn !== 'function' || typeof takeFn !== 'function') {
    throw new TypeError(`live: wasm exports must provide ${feedExport} and ${intentExport}`);
  }
  const enc = new TextEncoder();
  const dec = new TextDecoder();
  let inPtr = 0, inCap = 0, outPtr = 0, outCap = 0;
  const grow = (ptr, cap, need) => {
    if (ptr && cap >= need) return { ptr, cap };
    if (ptr) exports.blood_free(ptr, cap);
    const next = Math.max(256, need);
    const p = exports.blood_alloc(next, 16) >>> 0;
    if (!p) throw new Error(`live: wasm alloc failed (${next} bytes)`);
    return { ptr: p, cap: next };
  };
  return {
    feed(name, data) {
      const n = enc.encode(name);
      const d = enc.encode(data);
      const total = Math.max(1, n.length + d.length);
      ({ ptr: inPtr, cap: inCap } = grow(inPtr, inCap, total));
      const view = new Uint8Array(exports.memory.buffer, inPtr, total);
      view.set(n, 0);
      view.set(d, n.length);
      return feedFn(handle, inPtr, n.length, inPtr + n.length, d.length) | 0;
    },
    takeIntent(maxBytes = 4096) {
      let need = Math.max(1, maxBytes);
      for (;;) {
        ({ ptr: outPtr, cap: outCap } = grow(outPtr, outCap, need));
        const n = takeFn(handle, outPtr, outCap) >>> 0;
        if (n === 0) return '';
        if (n === INTENT_TOO_SMALL) {
          if (need >= 1 << 20) throw new RangeError('live: intent exceeds 1 MiB');
          need *= 8;
          continue;
        }
        if (n > outCap) throw new RangeError(`live: take_intent reported ${n} bytes for a ${outCap} byte buffer`);
        return dec.decode(new Uint8Array(exports.memory.buffer, outPtr, n));
      }
    },
    close() {
      if (inPtr) exports.blood_free(inPtr, inCap);
      if (outPtr) exports.blood_free(outPtr, outCap);
      inPtr = outPtr = inCap = outCap = 0;
    },
  };
}

/** POSTs one intent JSON body. Returns true on 2xx. */
export async function postIntent(url, json, { fetchImpl = fetch, signal, headers = {} } = {}) {
  const res = await fetchImpl(url, {
    method: 'POST',
    headers: { 'content-type': 'application/json', ...headers },
    body: json,
    signal,
  });
  return res.ok;
}

/** Drains one queued intent and POSTs it; returns the intent JSON or ''. */
export async function drainIntent(bridge, url, opts = {}) {
  const json = bridge.takeIntent(opts.maxBytes);
  if (!json) return '';
  await postIntent(url, json, opts);
  return json;
}
