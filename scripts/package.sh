#!/usr/bin/env bash
# Build the native library and pack dist/anyin233-switch-<version>-<target>.hyabundle.
set -euo pipefail
root="$(cd "$(dirname "$0")/.." && pwd)"
cd "$root"
HYA_BIN="${HYA_BIN:-hya}"
target="$(rustc -vV | sed -n 's/^host: //p')"
version="$(sed -n 's/^  version: "\(.*\)"$/\1/p' bundle/bundle.yaml)"
[ -d .sdk ] || ./scripts/fetch-sdk.sh
cargo build --release --locked
stage="$(mktemp -d)"
trap 'rm -rf "$stage"' EXIT
cp -r bundle/. "$stage/"
mkdir -p "$stage/native" dist
cp target/release/libhya_switch.so "$stage/native/"
"$HYA_BIN" bundle verify --strict "$stage"
out="dist/anyin233-switch-${version}-${target}.hyabundle"
"$HYA_BIN" bundle pack "$stage" "$out"
"$HYA_BIN" bundle verify --strict "$out"
echo "$out"
