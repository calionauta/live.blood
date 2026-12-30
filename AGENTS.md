# Agent Instructions

`live.blood` is the zero-dependency live-state transport (`deps: []`, `caps: []`): typed full snapshots over SSE plus a zero-dependency JS host (`js/live.js`).

## Workflow & Checks

- Run `blood guide` for syntax/laws, `blood guide std` for typed stdlib signatures, and `blood guide list` for all topics.
- After edits run `blood check`, `blood test`, `node --test js/live.test.mjs`, and `bandage --fail-on warn`.
- `examples/ui-web-counter/test.mjs` runs the real Wasm spike (see `examples/ui-web-counter/build.sh` for the local `serumui`/`motion` staging); it needs `object` wasm but no browser.
- Keep `deps: []` and `caps: []` in the root `package.blood`. SSE/HTTP glue and Wasm bridging stay in `js/live.js`; the Blood package stays pure codec + error codes.
- Preserve the documented contracts in `README.md`: one event = one full snapshot; `live_take_intent` returns `0xFFFFFFFF` when the buffer is too small; `drainIntent` throws on non-2xx; `live.Codec.Datastar` stays byte-compatible with `datastar.blood`'s `patch_signals`.
- Never publish a release without a passing `blood check`, `blood test`, `node --test`, and the headless Wasm example.
- **Scope & stdlib first:** Check `blood guide packages`, `std.sig`, and `pkg.sig` before writing helpers — never duplicate official Blood primitives (`html`, `std.Redacted`, `std.enc`, `std.url`, `std.bytes` SIMD), and keep test-only or optional tooling in separate `pkg/*` workspace members (`test_deps`).
- **Orthogonal, immediate-mode APIs:** Keep one primary verb per operation — let Blood carry the semantics (`mut buf`, defaulted `options = ...` with struct labels, `Vec.push`, `linear` frame tokens) instead of adding single-field wrappers, preset variants, or intermediate trees/buffers that force double passes.

## Language Convention

All code, identifiers, filenames, comments, and documentation must be in English.
