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
export const MAX_INTENT_BYTES = 1 << 20;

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
  let data = '';
  let hasData = false;
  let id = '';
  return (chunk) => {
    buf += chunk;
    let start = 0;
    let idx;
    try {
      while ((idx = buf.indexOf('\n', start)) !== -1) {
        let line = buf.slice(start, idx);
        start = idx + 1;
        if (line.endsWith('\r')) line = line.slice(0, -1);
        if (line === '') {
          if (hasData) {
            const ev = { event: event || 'message', data, id };
            event = '';
            data = '';
            hasData = false;
            onEvent(ev);
          } else {
            event = '';
            data = '';
            hasData = false;
          }
          continue;
        }
        if (line.startsWith(':')) continue;
        const c = line.indexOf(':');
        const field = c === -1 ? line : line.slice(0, c);
        let value = c === -1 ? '' : line.slice(c + 1);
        if (value.startsWith(' ')) value = value.slice(1);
        if (field === 'event') event = value;
        else if (field === 'data') {
          data = hasData ? `${data}\n${value}` : value;
          hasData = true;
        } else if (field === 'id') id = value;
      }
    } finally {
      buf = start === buf.length ? '' : buf.slice(start);
    }
  };
}

/**
 * Connects to an SSE endpoint and dispatches each event to `onEvent`.
 * Retries transient failures with jittered backoff (never above `maxRetryMs`)
 * until `signal` aborts. Fails fast (rejects) when the stream is not
 * text/event-stream or when the `onEvent` callback throws (a bug must not turn
 * into a reconnect loop); fatal exits abort the request and cancel the reader.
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
  const cap = Math.max(1, maxRetryMs);
  const baseRetry = Math.max(1, Math.min(retryMs, cap));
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
  let backoff = baseRetry;
  const nextDelay = () => {
    const delay = Math.min(cap, Math.round(backoff * (0.9 + Math.random() * 0.2)));
    backoff = Math.min(backoff * 2, cap);
    return delay;
  };
  try {
    while (!ctl.signal.aborted) {
      onStatus({ state: 'connecting' });
      let reader = null;
      const fatal = async (error) => {
        ctl.abort();
        if (reader) { try { await reader.cancel(); } catch { /* already closed */ } }
        onStatus({ state: 'fatal', error });
      };
      try {
        const res = await fetchImpl(url, {
          headers: { accept: 'text/event-stream', ...headers },
          signal: ctl.signal,
        });
        if (!res.ok) {
          try { await res.body?.cancel(); } catch { /* already closed */ }
          throw new Error(`live: SSE HTTP ${res.status}`);
        }
        if (!res.body) throw new Error(`live: SSE HTTP ${res.status}`);
        const ct = (res.headers.get('content-type') || '').split(';')[0].trim().toLowerCase();
        if (ct !== 'text/event-stream') {
          const err = new Error(`live: expected text/event-stream, got '${ct || 'none'}'`);
          err.fatal = true;
          try { await res.body.cancel(); } catch { /* already closed */ }
          throw err;
        }
        onStatus({ state: 'open' });
        backoff = baseRetry;
        const read = createSseParser((ev) => {
          backoff = baseRetry;
          try { onEvent(ev); } catch (err) { throw new CallbackError(err); }
        });
        reader = res.body.getReader();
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
          await fatal(err.cause);
          throw err.cause;
        }
        if (ctl.signal.aborted) break;
        if (err && err.fatal) {
          await fatal(err);
          throw err;
        }
        const delay = nextDelay();
        onStatus({ state: 'error', error: err, retryMs: delay });
        await sleep(delay);
        continue;
      }
      await sleep(nextDelay());
    }
  } finally {
    if (signal) signal.removeEventListener('abort', onAbort);
    onStatus({ state: 'closed' });
  }
}

/**
 * Bridge to a `ui.web` Wasm app. Reuses two scratch buffers (no per-event
 * allocation after warmup). `feed` returns the Wasm export's u32 (1 = applied,
 * 0 = rejected); `takeIntent` drains one intent JSON or returns ''. Intents are
 * capped at MAX_INTENT_BYTES; a larger one throws RangeError.
 */
export function wasmBridge(exports, handle, { feedExport = FEED_EXPORT, intentExport = INTENT_EXPORT } = {}) {
  const feedFn = exports?.[feedExport];
  const takeFn = exports?.[intentExport];
  if (typeof feedFn !== 'function' || typeof takeFn !== 'function') {
    throw new TypeError(`live: wasm exports must provide ${feedExport} and ${intentExport}`);
  }
  if (!(exports.memory instanceof WebAssembly.Memory)) {
    throw new TypeError('live: wasm exports must provide memory (WebAssembly.Memory)');
  }
  if (typeof exports.blood_alloc !== 'function' || typeof exports.blood_free !== 'function') {
    throw new TypeError('live: wasm exports must provide blood_alloc and blood_free');
  }
  const enc = new TextEncoder();
  const dec = new TextDecoder();
  let inPtr = 0, inCap = 0, outPtr = 0, outCap = 0;
  let inBuf = null;
  let inView = null;
  let retired = false;
  const retireIfTrap = (err) => {
    if (err instanceof WebAssembly.RuntimeError) {
      retired = true;
      inPtr = outPtr = inCap = outCap = 0;
      inBuf = inView = null;
    }
    throw err;
  };
  const assertAlive = () => {
    if (retired) throw new Error('live: wasm instance retired after trap; recreate instance and bridge');
  };
  const callWasm = (fn, ...args) => {
    try {
      return fn(...args);
    } catch (err) {
      retireIfTrap(err);
    }
  };
  // Allocate before freeing: a failed alloc leaves the caller's pointer valid.
  const grow = (ptr, cap, need) => {
    if (ptr && cap >= need) return { ptr, cap };
    const next = Math.max(256, need);
    const p = callWasm(exports.blood_alloc, next, 16) >>> 0;
    if (!p) throw new Error(`live: wasm alloc failed (${next} bytes)`);
    if (ptr) callWasm(exports.blood_free, ptr, cap);
    return { ptr: p, cap: next };
  };
  return {
    isRetired() {
      return retired;
    },
    feed(name, data) {
      assertAlive();
      const maxBytes = Math.max(1, (name.length + data.length) * 3);
      ({ ptr: inPtr, cap: inCap } = grow(inPtr, inCap, maxBytes));
      const buf = exports.memory.buffer;
      if (!inView || inBuf !== buf || inView.byteOffset !== inPtr || inView.byteLength !== inCap) {
        inBuf = buf;
        inView = new Uint8Array(buf, inPtr, inCap);
      }
      const { written: nLen } = enc.encodeInto(name, inView);
      const { written: dLen } = enc.encodeInto(data, inView.subarray(nLen));
      return callWasm(feedFn, handle, inPtr, nLen, inPtr + nLen, dLen) | 0;
    },
    takeIntent(maxBytes = 4096) {
      assertAlive();
      let need = Math.max(1, Math.min(maxBytes, MAX_INTENT_BYTES));
      for (;;) {
        ({ ptr: outPtr, cap: outCap } = grow(outPtr, outCap, need));
        const n = callWasm(takeFn, handle, outPtr, outCap) >>> 0;
        if (n === 0) return '';
        if (n === INTENT_TOO_SMALL) {
          if (need >= MAX_INTENT_BYTES) throw new RangeError(`live: intent exceeds ${MAX_INTENT_BYTES} bytes`);
          need = Math.min(need * 8, MAX_INTENT_BYTES);
          continue;
        }
        if (n > outCap) throw new RangeError(`live: take_intent reported ${n} bytes for a ${outCap} byte buffer`);
        return dec.decode(new Uint8Array(exports.memory.buffer, outPtr, n));
      }
    },
    close() {
      if (retired) {
        inPtr = outPtr = inCap = outCap = 0;
        inBuf = inView = null;
        return;
      }
      if (inPtr) callWasm(exports.blood_free, inPtr, inCap);
      if (outPtr) callWasm(exports.blood_free, outPtr, outCap);
      inPtr = outPtr = inCap = outCap = 0;
      inBuf = inView = null;
    },
  };
}

async function sendIntent(url, json, { fetchImpl = fetch, signal, headers = {} } = {}) {
  return fetchImpl(url, {
    method: 'POST',
    headers: { 'content-type': 'application/json', ...headers },
    body: json,
    signal,
  });
}

/** POSTs one intent JSON body. Returns true on 2xx. */
export async function postIntent(url, json, opts = {}) {
  const res = await sendIntent(url, json, opts);
  try { await res.body?.cancel(); } catch { /* already closed */ }
  return res.ok;
}

/**
 * Drains one queued intent and POSTs it. Returns the intent JSON when the
 * server answered 2xx, or '' when nothing was queued. A non-2xx response
 * throws (with `err.status` and `err.intent`) so a lost intent is never
 * reported as delivered.
 */
export async function drainIntent(bridge, url, opts = {}) {
  const json = bridge.takeIntent(opts.maxBytes);
  if (!json) return '';
  const res = await sendIntent(url, json, opts);
  try { await res.body?.cancel(); } catch { /* already closed */ }
  if (!res.ok) {
    const err = new Error(`live: intent POST failed with HTTP ${res.status}`);
    err.status = res.status;
    err.intent = json;
    throw err;
  }
  return json;
}
