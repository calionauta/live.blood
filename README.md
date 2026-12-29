# live.blood

Typed live state for Blood apps over SSE.

Your Blood server owns one `@derive(std.Json)` struct and publishes it as SSE
snapshots; a Blood client (a zero-import `ui.web` Wasm app, or anything else
that can feed bytes) decodes each event straight back into that same struct and
draws it with whatever UI it already uses. Local interactions leave the client
as **intents** (a JSON body POSTed back to the server).

This is a transport + codec, not a UI framework: no reactivity graph, no
attributes, no routing, no state container. The app's own `Model` stays the
single state.

- `deps: []`, `caps: []` — pure Blood, zero dependencies.
- `js/live.js` — zero-dependency ES module (SSE reader + reconnect, Wasm
  bridge, intent POST). No build step; works in browsers and Node 22.

## Wire rules

One event carries **one full snapshot** of the struct.

| Codec | SSE `event:` | SSE `data:` |
|---|---|---|
| `live.Codec.Native` | `live-patch` | bare JSON |
| `live.Codec.Datastar` | `datastar-patch-signals` | `signals <JSON>` |

`live.encode<T>(value, codec, id)` writes one SSE frame;
`live.decode<T>(name, data, codec)` decodes one received event into `T` and
fails fast with `live.Error`:

- `WrongEvent` — the event name does not match the codec
- `MissingPayload` — Datastar event with no `signals ` data line
- `InvalidJson` — payload does not decode into `T` (including two separate
  JSON documents jammed into one event)

The Datastar codec ignores other data lines (`onlyIfMissing`, etc.) and joins
multi-line JSON payloads with `\n`. There is no merge-patch application: the
server sends the whole struct; a Datastar HTML page consuming the same
endpoint still merges it correctly.

## Wasm contract (`ui.web`)

Wasm modules hosted by `pkg/ui/web` are zero-import — they cannot open a
socket. The host JavaScript owns the transport and calls two exports on the
app wrapper (see `examples/ui-web-counter/frame.blood`):

```blood
// name/data are the SSE event name and joined data payload (UTF-8 slices)
@export("live_feed")
pub fn live_feed(handle: u64, name: [u8], data: [u8]) -> u32

// drains the app's queued intent JSON into `out` (returns bytes written, 0 = none)
@export("live_take_intent")
pub fn live_take_intent(handle: u64, mut out: [u8]) -> u32
```

Host side:

```js
import { connect, feedWasm, takeIntent, postIntent } from './js/live.js'

const ctl = new AbortController()
connect({
  url: '/sse',
  signal: ctl.signal,
  onEvent: (ev) => feedWasm(exports, handle, ev.event, ev.data),
})
// after each frame step that handled input:
const intent = takeIntent(exports, handle)
if (intent) await postIntent('/intent', intent)
```

**Getting the frame to redraw (has to be done by the app wrapper).** A patch
arrives outside any UI event, so `ui.web` will not rebuild the view on its own.
After applying the snapshot, ask the scene for a rebuild:

```blood
s.surface.win.pending = s.surface.win.pending.join(
    ui.engine.FrameKind.Rebuild { cause: ui.engine.Cause.Msg })
```

## Layout

```
src/live.blood        Codec, Error, encode<T>, decode<T>
src/live_tests.blood  codec round-trips and failure cases
js/live.js            SSE parser/reconnect, Wasm bridge, intent POST
js/live.test.mjs      node --test (SSE parser, reconnect, 503 retry)
examples/ui-web-counter/  spike: SerumUI + ui.web + live, headless Node test
```

## Status (spike, 2026-12-29)

Verified headlessly in Node against a real Blood v0.0.25 Wasm build:

- `ui.web` + SerumUI (`number_ticker`, `button`) builds to a **zero-import**
  Wasm module (892,073 bytes unoptimized; includes `std`, `ui`, `ui.web`,
  `serumui`, `motion`).
- SSE snapshot → `live_feed` → SerumUI redraw works; key event → reducer →
  `live_take_intent` → POST intent → server broadcast → SSE → redraw works.
- Reconnect after a closed stream resumes; 2000 patches leave linear memory
  unchanged.
- The Datastar codec consumes a hand-written `datastar-patch-signals` frame.

Not verified yet: a real browser canvas render, a Blood `pkg/http` SSE server
(example uses a Node server), and a live `datastar.blood` endpoint.

## Relationship to `datastar.blood`

`datastar.blood` is the Datastar v1 SDK (SSE writer, attributes, lint, bundle).
`live.Codec.Datastar` speaks its `datastar-patch-signals` format, so one
endpoint can feed both HTML Datastar pages and Blood clients. `datastar.blood`
no longer ships its own `bloodstream` stream package; this repo replaces it.
