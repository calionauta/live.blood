# ui-web-counter — the spike

Minimal proof that a SerumUI app on `pkg/ui/web` can be driven by `live.blood`:

- `view.blood` — `namespace preview`: `Model { count, label, pending_intent }`,
  typed `Intent { inc }`, `Msg.Increment`, `draw` with SerumUI `number_ticker` + `button`.
- `frame.blood` — the standard `ui.web` surface wrapper (copied from Blood's
  `tools/ui-preview/frame.blood`) plus `live_feed` (`live.decode_auto`) and
  `live_take_intent` (`live.drain_intent`).
- `build.sh` — stages Blood v0.0.28 libs + SerumUI + `live` core into
  `.stage/` and builds `out/surface.wasm` (uses Blood `0.0.27+` in-process
  `libLLVM` on Linux and passes `--wasm-stack-size "$WASM_STACK_SIZE"` when set).
- `test.mjs` — headless integration test: real Wasm, real SSE over HTTP.

## Run

```sh
BLOOD_SRC=$HOME/tmp/blood-0028 SERUMUI_SRC=$HOME/tmp/serumui-recon/serumui \
  bash examples/ui-web-counter/build.sh
node examples/ui-web-counter/test.mjs
```

`BLOOD_SRC` must be an `anomalyco/blood` v0.0.28 checkout (the build stages
its `std`, `pkg/ui`, `pkg/ui/web`, `pkg/motion`, `pkg/gpu`, ...).
`SERUMUI_SRC` is `rishabhx29/serumui`.

## What the test asserts

1. `WebAssembly.Module.imports(wasm).length === 0`.
2. `live-patch` snapshot → SerumUI draws the patched value (`42`, `clicks`,
   `Increment`).
3. Key event `'i'` → reducer increments the model and queues `{"inc":1}`;
   `live_take_intent` drains it (bridge reuses buffers); next draw shows `43`.
4. Real SSE server: snapshot arrives, stream closes, client reconnects and
   receives it again.
5. Intent round-trip: key → `take_intent` → `POST /intent` → server broadcast
   → SSE → `live_feed` → drawn label `after-intent`.
6. A `datastar-patch-signals` frame decodes through the Datastar codec.
7. 2000 patches: linear memory does not grow.

## Findings

- **Redraw needs an explicit rebuild request.** A snapshot mutates the model
  outside the UI event loop, so `ui.web` skips `draw` on the next tick. The
  wrapper sets `surface.win.pending = pending.join(Rebuild { cause: Msg })`
  (fields are public). Without it the text plane keeps the old frame.
- **SerumUI compiles into a zero-import `ui.web` module** without changes;
  `allow_callbacks: ["blood_ui_live_relayout_cb"]` is not needed on the Wasm
  path.
- `live.Codec.Datastar` needs no Datastar dependency: it is an event name, a
  `signals ` prefix, and a whole-struct decode. `onlyIfMissing` other than
  `false` is refused (`UNSUPPORTED_DIRECTIVE`) instead of silently applied.
- `live_take_intent` must answer `0xFFFFFFFF` when `out` is too small; the JS
  bridge sees the sentinel, grows the buffer and retries.
- The stub server here is Node; a Blood `pkg/http` server is the next step.
- Browser canvas rendering of this module was not exercised (headless only).
