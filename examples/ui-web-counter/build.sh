#!/usr/bin/env bash
# Stage and build the spike client as a zero-import wasm32 `ui.web` module.
# Needs a Blood v0.0.30 checkout (BLOOD_SRC) and a SerumUI checkout (SERUMUI_SRC).
set -euo pipefail
here="$(cd "$(dirname "$0")" && pwd)"
root="${BLOOD_SRC:-$HOME/tmp/blood-0028}"
serumui="${SERUMUI_SRC:-$HOME/tmp/serumui-recon/serumui}"
blood="${BLOOD:-blood}"
stage="$here/.stage"
out="$here/out"
rm -rf "$stage/pkg"
mkdir -p "$stage/pkg/preview" "$out"

libs=(std pkg/verify pkg/abi pkg/color pkg/gpu pkg/motion pkg/ui)
for lib in "${libs[@]}"; do
    rsync -ac --delete "$root/$lib/" "$stage/$lib/"
done
for lib in pkg/ui/tokens pkg/ui/authority pkg/ui/doc pkg/ui/handoff pkg/ui/render_plan pkg/ui/web; do
    mkdir -p "$stage/$lib"
    rsync -ac --delete "$root/$lib/" "$stage/$lib/"
done
# live core: copy source verbatim (package root has no src/ dir convention; stage expects one)
mkdir -p "$stage/pkg/live/src"
rsync -ac --delete "$here/../../src/" "$stage/pkg/live/src/"
sed '/toolchain/d' "$here/../../package.blood" > "$stage/pkg/live/package.blood"
# serumui
rsync -ac --delete --exclude gallery --exclude .git --exclude .blood "$serumui/" "$stage/pkg/serumui/"
# Staged SerumUI repins its .Blood deps to the staged workspace members (wasm needs no relayout callback).
cat > "$stage/pkg/serumui/package.blood" <<'PKG'
Package {
    name: "serumui"
    deps: [
        Dep { name: "ui", source: .Path { path: "../ui" }, allow_ffi: true },
        Dep { name: "motion", source: .Path { path: "../motion" } },
    ]
}
PKG
printf 'Workspace { members: [%s, %s, %s] }\n' \
    '"std", "pkg/verify", "pkg/abi", "pkg/color", "pkg/gpu", "pkg/motion", "pkg/ui"' \
    '"pkg/ui/tokens", "pkg/ui/authority", "pkg/ui/doc", "pkg/ui/handoff", "pkg/ui/render_plan"' \
    '"pkg/ui/web", "pkg/serumui", "pkg/live", "pkg/preview"' > "$stage/workspace.blood"
cp "$here/frame.blood" "$here/view.blood" "$here/package.blood" "$stage/pkg/preview/"
build_args=(preview --cdylib --target wasm32-unknown-unknown -o surface.wasm)
if [ -n "${WASM_STACK_SIZE:-}" ]; then
    build_args+=(--wasm-stack-size "$WASM_STACK_SIZE")
fi
(
    cd "$stage"
    export BLOOD_STD_STORE=0
    "$blood" --db db load .
    "$blood" --db db build "${build_args[@]}"
)
cp "$stage/surface.wasm" "$out/surface.wasm"
cp "$root/pkg/ui/web/js/"{abi.js,trap.js,host.js,window.js,render.js,editor.js} "$out/"
cp "$root/pkg/ui/linux/shaders.wgsl.inc" "$out/ui.wgsl"
ls -la "$out/surface.wasm"
