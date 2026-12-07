#!/usr/bin/env bash
# Download the hya ABI v3 Rust SDK published with a hya release into .sdk/.
set -euo pipefail
HYA_VERSION="${HYA_VERSION:-0.60.0}"
SDK_VERSION="${SDK_VERSION:-0.1.0}"
TARGET="${TARGET:-x86_64-unknown-linux-gnu}"
root="$(cd "$(dirname "$0")/.." && pwd)"
name="hya-abi-v3-sdk-${SDK_VERSION}-${TARGET}.tar.gz"
tmp="$(mktemp -d)"
trap 'rm -rf "$tmp"' EXIT
gh release download "v${HYA_VERSION}" -R chrono-foundry/hya -D "$tmp" -p "$name" -p ABI-SDK-SHA256SUMS
(cd "$tmp" && sha256sum -c --ignore-missing ABI-SDK-SHA256SUMS)
rm -rf "${root:?}/.sdk"
mkdir -p "$root/.sdk"
tar -xzmf "$tmp/$name" -C "$root/.sdk"
echo "SDK ${SDK_VERSION} (${TARGET}) from hya v${HYA_VERSION} in .sdk/"
