// live.js — zero-dependency SSE transport for typed live state in Blood ui.web apps.
// It only moves bytes: SSE reader with reconnect, POST of intents, and the
// bridge that hands an event to a zero-import Wasm export (`live_feed`).

const encoder = new TextEncoder()
const decoder = new TextDecoder()

const DEFAULT_RETRY_MS = 1000
const MAX_RETRY_MS = 15000

/**
 * Incremental SSE parser. Calls `onEvent({ event, data, id })` on each dispatch.
 * Returns a function that consumes decoded text chunks.
 */
export function createSseParser(onEvent) {
  let buf = ''
  let event = ''
  let data = []
  let id = ''
  return (chunk) => {
    buf += chunk
    let start = 0
    let idx
    while ((idx = buf.indexOf('\n', start)) !== -1) {
      let line = buf.slice(start, idx)
      start = idx + 1
      if (line.endsWith('\r')) line = line.slice(0, -1)
      if (line === '') {
        if (data.length > 0) {
          onEvent({ event: event || 'message', data: data.join('\n'), id })
        }
        event = ''
        data = []
        continue
      }
      if (line.startsWith(':')) continue
      const colon = line.indexOf(':')
      const field = colon === -1 ? line : line.slice(0, colon)
      let value = colon === -1 ? '' : line.slice(colon + 1)
      if (value.startsWith(' ')) value = value.slice(1)
      if (field === 'event') event = value
      else if (field === 'data') data.push(value)
      else if (field === 'id') id = value
    }
    buf = buf.slice(start)
  }
}

function sleep(ms, signal) {
  return new Promise((resolve) => {
    if (signal.aborted) return resolve()
    const onAbort = () => {
      clearTimeout(timer)
      resolve()
    }
    const timer = setTimeout(() => {
      signal.removeEventListener('abort', onAbort)
      resolve()
    }, ms)
    signal.addEventListener('abort', onAbort, { once: true })
  })
}

/**
 * Connects to an SSE endpoint and keeps reconnecting until `signal` aborts.
 * `onEvent` receives every dispatched event; `onStatus` receives state changes.
 */
export async function connect({
  url,
  onEvent,
  onStatus = () => {},
  signal,
  fetchImpl = fetch,
  retryMs = DEFAULT_RETRY_MS,
  maxRetryMs = MAX_RETRY_MS,
}) {
  const ctl = new AbortController()
  const onAbort = () => ctl.abort()
  if (signal) {
    if (signal.aborted) return
    signal.addEventListener('abort', onAbort, { once: true })
  }
  let backoff = retryMs
  try {
    while (!ctl.signal.aborted) {
      onStatus({ state: 'connecting' })
      try {
        const res = await fetchImpl(url, {
          headers: { accept: 'text/event-stream' },
          signal: ctl.signal,
        })
        if (!res.ok || !res.body) throw new Error(`live: SSE HTTP ${res.status}`)
        onStatus({ state: 'open' })
        backoff = retryMs
        const read = createSseParser((ev) => {
          backoff = retryMs
          onEvent(ev)
        })
        const reader = res.body.getReader()
        while (true) {
          const { value, done } = await reader.read()
          if (done) break
          read(decoder.decode(value, { stream: true }))
        }
        read(decoder.decode())
        if (!ctl.signal.aborted) onStatus({ state: 'reconnect', retryMs: backoff })
      } catch (error) {
        if (ctl.signal.aborted) break
        onStatus({ state: 'error', error, retryMs: backoff })
      }
      await sleep(backoff, ctl.signal)
      backoff = Math.min(backoff * 2, maxRetryMs)
    }
  } finally {
    if (signal) signal.removeEventListener('abort', onAbort)
    onStatus({ state: 'closed' })
  }
}

/** Allocs a scratch buffer, copies UTF-8 into Wasm memory and frees it. */
function withUtf8(exports, parts, fn) {
  const encoded = parts.map((p) => encoder.encode(p))
  const total = Math.max(1, encoded.reduce((n, b) => n + b.length, 0))
  const ptr = exports.blood_alloc(total, 16) >>> 0
  if (!ptr) throw new Error('live: wasm alloc failed')
  const mem = new Uint8Array(exports.memory.buffer, ptr, total)
  let at = 0
  const offsets = encoded.map((b) => {
    mem.set(b, at)
    const o = at
    at += b.length
    return o
  })
  try {
    return fn(ptr, offsets, encoded)
  } finally {
    exports.blood_free(ptr, total)
  }
}

/** Hands one event to the app's `live_feed(handle, name, data)` export. */
export function feedWasm(exports, handle, name, data) {
  return withUtf8(exports, [name, data], (ptr, [nOff, dOff], [n, d]) =>
    exports.live_feed(handle, ptr + nOff, n.length, ptr + dOff, d.length) | 0,
  )
}

/** Reads and clears the app's pending intent JSON (`live_take_intent`), if any. */
export function takeIntent(exports, handle, maxBytes = 4096) {
  const cap = Math.max(1, maxBytes)
  const ptr = exports.blood_alloc(cap, 16) >>> 0
  if (!ptr) throw new Error('live: wasm alloc failed')
  try {
    const n = exports.live_take_intent(handle, ptr, cap) >>> 0
    if (!n) return ''
    return decoder.decode(new Uint8Array(exports.memory.buffer, ptr, n).slice())
  } finally {
    exports.blood_free(ptr, cap)
  }
}

/** POSTs one intent JSON body. */
export async function postIntent(url, json, fetchImpl = fetch) {
  const res = await fetchImpl(url, {
    method: 'POST',
    headers: { 'content-type': 'application/json' },
    body: json,
  })
  return res.ok
}

/** Sends the app's pending intent, if it queued one; returns whether it did. */
export async function drainIntent(url, exports, handle, fetchImpl = fetch, maxBytes = 4096) {
  const json = takeIntent(exports, handle, maxBytes)
  if (!json) return false
  return postIntent(url, json, fetchImpl)
}
