# live.blood

Typed live state for Blood apps over SSE.

Your Blood server owns one `@derive(std.Json)` struct and publishes it as SSE
snapshots; a Blood client (a zero-import `ui.web` Wasm app, or anything else
that can feed bytes) decodes each event straight from `[u8]` back into that same
struct and draws it with whatever UI it already uses. Local interactions leave
the client as **intents** (a JSON body POSTed back to the server).

This is a transport + codec, not a UI framework: no reactivity graph, no
attributes, no routing, no state container. The app's own `Model` stays the
single state.

- `deps: []`, `caps: []` — pure Blood, zero dependencies.
- `js/live.js` — zero-dependency ES module (SSE reader + reconnect, Wasm
  bridge, intent POST). No build step; works in browsers and Node 22.

## Install

```blood
Dep { name: "live", source: .Git { url: "https://github.com/calionauta/live.blood.git", tag: "v0.1.6" } }
```

```sh
blood pkg add github:calionauta/live.blood@v0.1.6 --name live
```

Copy `js/live.js` into the web host that instantiates the `ui.web` Wasm module
(it is a single standalone ES module, no build step).

## Wire rules

One event carries **one full snapshot** of the struct.

| Codec | SSE `event:` | SSE `data:` |
|---|---|---|
| `live.Codec.Native` | `live-patch` | bare JSON |
| `live.Codec.Datastar` | `datastar-patch-signals` | `signals <JSON>` |

Encoding (`codec: Codec = .Native`, `id: u64 = 0u64` have defaults):

- `live.write<T>(mut buf, value, codec, id)` — measures into a 1024-byte stack scratch, calls `buf.reserve` once, and appends one full SSE frame directly into `buf` (zero heap allocations when `buf` has capacity and the JSON fits 1024 B; single allocation on a fresh `Bytes.new()`).
- `live.encode<T>(value, codec, id) -> str` — delegates to `write` on `Bytes.new()` (single heap allocation).
- `live.write_data<T>(mut buf, value, codec)` / `live.encode_data<T>(value, codec) -> str` — writes/encodes only the SSE `data` payload body (`<JSON>` for `Native`, `signals <JSON>` for `Datastar`) for APIs like `http.SseFrame`.

Decoding and codec lookup (zero-copy `[u8]` slices; `str` coerces directly):

- `live.decode<T>(name, data, codec = .Native) -> T fails { Error }`
- `live.decode_auto<T>(name, data) -> T fails { Error }` — detects the codec from `name` and decodes in one pass (zero intermediate heap allocations on single-line payloads).
- `live.Codec.from_event_name(name: [u8]) -> Option<Codec>` — exact event-name lookup without allocating.
- `live.Codec.from_str(s: [u8]) -> Option<Codec>` — ASCII case-insensitive, whitespace-trimmed parser for `"native"` / `"datastar"`.

Custom `std.Json` implementations that emit raw `\n`, `\r\n`, or `\r` are safely
split across SSE `data:` lines so they cannot inject frame breaks.

On malformed input, decoding fails fast with `live.Error`:

- `WrongEvent` (`WRONG_EVENT`) — the event name does not match the codec
- `MissingPayload` (`MISSING_SIGNALS`) — Datastar event with no `signals ` data line
- `UnsupportedDirective` (`UNSUPPORTED_DIRECTIVE`) — bare `onlyIfMissing` or `onlyIfMissing` with a space/tab value other than `false` (merge-only semantics are not applied client-side, so it is refused instead of silently ignored; unrelated directive names like `onlyIfMissingExtra` are ignored as unknown data lines)
- `InvalidJson` (`INVALID_JSON`) — payload does not decode into `T` (including two separate JSON documents jammed into one event)

`live.Error.code(e)` returns the stable string form. The Datastar codec strips
CRLF line endings via `std.bytes.next_line`, joins multi-line JSON payloads with
`\n`, and ignores unknown data lines. There is no merge-patch application: the
server sends the whole struct; a Datastar HTML page consuming the same endpoint
still merges it correctly.

## Wasm contract (`ui.web`)

Wasm modules hosted by `pkg/ui/web` are zero-import — they cannot open a
socket. The host JavaScript owns the transport and calls two exports on the
app wrapper (see `examples/ui-web-counter/frame.blood`):

```blood
// name/data are the SSE event name and joined data payload (UTF-8 slices)
@export("live_feed")
pub fn live_feed(handle: u64, name: [u8], data: [u8]) -> u32 {
    let .Some(s) = std.hot.try_box_take<State>(handle) else { return 0u32 }
    defer { std.hot.box_put<State>(handle, move s) }
    match try live.decode_auto<Snapshot>(name, data) {
        .Ok(snap) => { /* apply snap and request rebuild */ 1u32 }
        .Err(_) => 0u32
    }
}

// drains the app's queued intent JSON straight into `out`.
// returns bytes written; 0 = no intent; live.INTENT_TOO_SMALL (0xFFFFFFFF) = buffer too small
@export("live_take_intent")
pub fn live_take_intent(handle: u64, mut out: [u8]) -> u32 {
    let .Some(s) = std.hot.try_box_take<State>(handle) else { return 0u32 }
    defer { std.hot.box_put<State>(handle, move s) }
    live.drain_intent<Intent>(mut s.model.pending_intent, mut out)
}
```

`live.drain_intent<T>(mut pending: Option<T>, mut out: [u8]) -> u32` encodes a
typed `@derive(std.Json)` intent straight into Wasm linear memory with zero heap
allocations and leaves `pending` intact if `out` is too small. For raw `str`
outboxes, `live.drain_intent_str(mut outbox: str, mut out: [u8]) -> u32` uses
bulk slice copy (`std.slice.copy_bytes`) with the same contract.

Host side (`wasmBridge` validates `memory`, `blood_alloc`, `blood_free`, and
both exports up front; uses `TextEncoder.encodeInto` into a cached view of Wasm
linear memory — zero per-event host allocations after warmup, automatically
refreshing across `memory.grow()` — and grows the intent buffer when the app
answers `0xFFFFFFFF`, up to `MAX_INTENT_BYTES = 1 MiB`):

```js
import { connect, wasmBridge, drainIntent } from './js/live.js'

const bridge = wasmBridge(exports, handle)
const ctl = new AbortController()
connect({
  url: '/sse',
  signal: ctl.signal,
  onEvent: (ev) => { if (!bridge.feed(ev.event, ev.data)) console.warn('rejected patch', ev.event) },
})
// after each frame step that handled input:
await drainIntent(bridge, '/intent') // throws if the POST is non-2xx (err.status, err.intent)
```

`drainIntent` returns the intent JSON on 2xx, `''` when nothing was queued, and
throws on a non-2xx POST (the Wasm outbox was already drained, so `err.intent`
carries the JSON for a retry). `postIntent`, `drainIntent`, and non-2xx/non-SSE
paths in `connect` cancel response bodies immediately so keep-alive sockets
recycle cleanly. `createSseParser` resets event state and consumes the parsed
buffer prefix in `finally`, so standalone callers that catch callback errors do
not replay or corrupt subsequent events.

`connect()` fails fast (rejects) when the response is not `text/event-stream`
(misconfigured endpoint, 200 HTML login page) or when `onEvent` throws — a
callback bug must not become a reconnect loop. Transient HTTP failures and
closed streams retry with jittered exponential backoff.

**Reconnect policy:** the server sends the current full snapshot on every
(re)connect; no `Last-Event-ID` replay is attempted.

**Getting the frame to redraw (has to be done by the app wrapper).** A patch
arrives outside any UI event, so `ui.web` will not rebuild the view on its own.
After applying the snapshot, ask the scene for a rebuild:

```blood
s.surface.win.pending = s.surface.win.pending.join(
    ui.engine.FrameKind.Rebuild { cause: ui.engine.Cause.Msg })
```

## Benchmarks (Blood 0.0.28, `-O3`, `--samples 30`)

Measured on Linux x86\_64 with `blood bench --samples 30` comparing `v0.1.4` (`04879e5`) and `v0.1.6` (with 1024 B stack scratch; 640 B showed no measurable win over 1024 B):

| Benchmark | `v0.1.4` median | `v0.1.6` median | Speedup |
|---|---:|---:|---:|
| `bench_encode_native` (`encode`) | 367.1 ns | 220.0 ns | 1.67× |
| `bench_encode_datastar` (`encode`) | 359.3 ns | 224.5 ns | 1.60× |
| `bench_decode_native` (`decode`) | 167.9 ns | 140.7 ns | 1.19× |
| `bench_decode_datastar` (`decode`) | 321.8 ns | 163.5 ns | 1.97× |
| `bench_write_native_reuse` (`write` into reused `Bytes`) | — | 175.1 ns | 2.10× vs `v0.1.4` `encode` |
| `bench_write_datastar_reuse` (`write` into reused `Bytes`) | — | 176.1 ns | 2.04× vs `v0.1.4` `encode` |
| `bench_encode_data_datastar` (`encode_data`) | — | 197.6 ns | — |
| `bench_decode_auto_datastar_bytes` (`decode_auto` on `[u8]`) | — | 163.4 ns | 1.97× vs `v0.1.4` `decode` |
| `bench_drain_intent_typed` (`drain_intent` into `[u8; 128]`) | — | 35.1 ns | — |
| `bench_encode_large_datastar` (529 B DTO) | — | 545.1 ns | — |
| `bench_write_large_reuse` (529 B DTO, reused `Bytes`) | — | 494.2 ns | — |

All 11 benchmarks report `1.0 MiB` peak RSS.

## Layout

```
src/live.blood        Codec, Error (+ .code()), write/encode/write_data/encode_data, decode/decode_auto, drain_intent/drain_intent_str, INTENT_TOO_SMALL
src/live_tests.blood  exact frame text, defaults, streaming, >1024 B payloads, newline escaping, CRLF/directive/multiline/[u8] decode, typed intent draining
bench/src/bench.blood micro-benchmarks for snapshot encoding, decoding, and intent draining
js/live.js            SSE parser/reconnect, encodeInto wasmBridge, intent POST
examples/ui-web-counter/  spike: SerumUI + ui.web + live, headless Node test
```

## Use with Datastar HTML pages

A Blood server can feed an HTML Datastar page and a Blood client from the same
route: send `live.encode(snapshot, live.Codec.Datastar, id)` (or `live.write`
into a `std.bytes.Bytes` response buffer, or `live.encode_data` for
`http.SseFrame`) and serve `datastar.js` (from `datastar.blood`'s embedded
bundle). The frame is byte-compatible with `datastar.blood`'s
`datastar.patch_signals` — verified by a cross-workspace test where
`live.decode` consumes the event produced by `datastar.patch_signals_event` and
the `live.encode` frame carries the same event/data the SDK writer sends.

```blood
live.write(mut response_buf, snapshot, .Datastar, seq)
// http: flush `response_buf` as one text/event-stream chunk
```

Native (non-Wasm) Blood clients need no JS: read the SSE stream with
`pkg/http` and call `live.decode<T>(event_name, data)` per event;
`live.write<T>` / `live.encode<T>` is all the server side needs.

## Status (v0.1.6, 2026-12-30)

Core codec and JS host target Blood `0.0.28`:

- Zero-copy `[u8]` `decode` / `decode_auto` using `std.bytes.next_line` (handles CRLF directives cleanly) and single-line fast-path `std.json.decode_bytes<T>`, with strict `onlyIfMissing` directive-boundary parsing (bare `onlyIfMissing` refused; `onlyIfMissingExtra` ignored).
- Direct `std.bytes.Bytes` writers (`write`, `write_data`) with upfront `buf.reserve` after measuring into a 1024-byte stack scratch; `encode` / `encode_data` delegate directly to `write` / `write_data` on `Bytes.new()` (single heap allocation, zero code duplication), with raw-newline SSE framing guards and defaulted `codec` / `id` arguments.
- `live.INTENT_TOO_SMALL`, `live.drain_intent<T>` (zero-alloc direct-to-Wasm-linear-memory intent encoding), and `live.drain_intent_str` (bulk `std.slice.copy_bytes`).
- `js/live.js`: `wasmBridge` validates `memory`, `blood_alloc`, and `blood_free` up front, uses `TextEncoder.encodeInto` into a cached `memory.grow()`-safe linear-memory view; `createSseParser` uses a string accumulator and resets state + consumed buffer prefix in `finally`; response bodies are cancelled on `postIntent`, `drainIntent`, and non-2xx/non-SSE `connect` responses.
- **Blood `0.0.27+` Wasm trap retirement:** `wasmBridge` tracks retirement on `WebAssembly.RuntimeError` traps (`bridge.isRetired()`), skips `blood_free` in `close()` after a trap (so `finally { bridge.close(); }` never masks the original trap), and fails fast on subsequent `feed()` / `takeIntent()` calls until the caller recreates the Wasm instance and bridge.
- GitHub Actions CI runs `blood check`, `blood test`, `blood lint`, `node --test js/live.test.mjs`, and `bandage --fail-on warn`.
- Verified in `v0.1.5` with a standalone Blood `0.0.28` zero-import `wasm32-unknown-unknown` `--opt 2` cdylib (96,556 bytes, 0 imports) driven from Node 22 via `js/live.js`: HTTP SSE CRLF + `onlyIfMissing false` + multi-byte UTF-8 (`"ação 🚀 café"`), non-`Copy` typed `drain_intent` `INTENT_TOO_SMALL` retry, 2,000-patch linear-memory stability (`1,179,648` bytes unchanged), and real Wasm trap retirement.
- `examples/ui-web-counter/` updated to idiomatic `match try live.decode_auto` and typed `live.drain_intent<Intent>` (keeping exact `{"inc":1}` wire JSON). The full SerumUI spike was previously verified headlessly in Node against a Blood v0.0.25 Wasm build (893,539 bytes unoptimized).
- 14 Blood tests, 17 JS tests (`node --test js/live.test.mjs`), `blood lint` clean (0 findings), `bandage --fail-on warn` & `bandage complexity` clean (0 findings, 0.0% duplicated).

Not verified yet: a real browser canvas render, a Blood `pkg/http` SSE server
(example uses a Node server), and re-running the external SerumUI Wasm spike
against a `v0.0.28` + `SERUMUI_SRC` checkout.

## Relationship to `datastar.blood`

`datastar.blood` is the Datastar v1 SDK (SSE writer, attributes, lint, bundle).
`live.Codec.Datastar` speaks its `datastar-patch-signals` format, so one
endpoint can feed both HTML Datastar pages and Blood clients. `datastar.blood`
no longer ships its own `bloodstream` stream package; this repo replaces it.
