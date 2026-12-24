#!/usr/bin/env bash
# Run formal/check.sh with pinned tools: Verus, TLA+ tools, Lean and Rust 1.100.0,
# plus a pinned Temurin JRE for TLC. Downloads are verified against fixed SHA-256
# digests and cached in ${FORMAL_CACHE:-~/.cache/dfs-formal}.
#
# Linux x86_64 only. Missing prerequisites (curl, unzip, rustup, ...) make the
# script fail; nothing is installed system-wide.
set -euo pipefail

VERUS_RELEASE="0.2026.11.22.1ce6a59"
VERUS_URL="https://github.com/verus-lang/verus/releases/download/release%2F${VERUS_RELEASE}/verus-${VERUS_RELEASE}-x86-linux.zip"
VERUS_SHA256="c955d5958877f4f907cce80aa996d4239a481984829d82e325938c7bf242b0db"
TLA_URL="https://github.com/tlaplus/tlaplus/releases/download/v1.7.4/tla2tools.jar"
TLA_SHA256="936a262061c914694dfd669a543be24573c45d5aa0ff20a8b96b23d01e050e88"
JRE_VERSION="25.0.5.1+2"
JRE_URL="https://github.com/adoptium/temurin25-binaries/releases/download/jdk-25.0.5.1%2B2/OpenJDK25U-jre_x64_linux_hotspot_25.0.5.1_2.tar.gz"
JRE_SHA256="2edef9e4f81ec5ee426d023336d4cfbd7b4644e99884e7a73a6a867b70b17acf"
LEAN_VERSION="4.37.1"
LEAN_URL="https://github.com/leanprover/lean4/releases/download/v${LEAN_VERSION}/lean-${LEAN_VERSION}-linux.tar.zst"
LEAN_SHA256="dd354d8f12414de3ca9c53290c70c38f4272bd6d6c9b659da24fd3438873bea1"
RUST_TOOLCHAIN="1.100.0"

root=$(cd "$(dirname "$0")/.." && pwd)
CACHE="${FORMAL_CACHE:-${XDG_CACHE_HOME:-$HOME/.cache}/dfs-formal}"

for cmd in curl sha256sum unzip tar zstd rustup cargo; do
    command -v "$cmd" >/dev/null || { echo "error: $cmd is required" >&2; exit 1; }
done
if [ "$(uname -s)-$(uname -m)" != "Linux-x86_64" ]; then
    echo "error: pinned tools are for Linux x86_64 only" >&2
    exit 1
fi
mkdir -p "$CACHE"

fetch() { # url sha256 dest
    local url=$1 sha=$2 dest=$3
    if [ -f "$dest" ] && echo "$sha  $dest" | sha256sum -c --status; then
        return 0
    fi
    curl -fsSL --retry 3 -o "$dest.tmp" "$url"
    if ! echo "$sha  $dest.tmp" | sha256sum -c --status; then
        echo "error: SHA-256 mismatch for $url" >&2
        rm -f "$dest.tmp"
        exit 1
    fi
    mv "$dest.tmp" "$dest"
}

unpack() { # archive dir command...
    local archive=$1 dir=$2
    shift 2
    [ -d "$dir" ] && return 0
    rm -rf "$dir.tmp" && mkdir -p "$dir.tmp"
    "$@" "$archive" "$dir.tmp"
    mv "$dir.tmp" "$dir"
}

fetch "$VERUS_URL" "$VERUS_SHA256" "$CACHE/verus-${VERUS_RELEASE}.zip"
unpack "$CACHE/verus-${VERUS_RELEASE}.zip" "$CACHE/verus-${VERUS_RELEASE}" \
    sh -c 'unzip -q "$0" -d "$1"'
VERUS="$CACHE/verus-${VERUS_RELEASE}/verus-x86-linux/verus"

fetch "$TLA_URL" "$TLA_SHA256" "$CACHE/tla2tools-1.7.4.jar"

fetch "$JRE_URL" "$JRE_SHA256" "$CACHE/jre-${JRE_VERSION}.tar.gz"
unpack "$CACHE/jre-${JRE_VERSION}.tar.gz" "$CACHE/jre-${JRE_VERSION}" \
    sh -c 'tar -xzf "$0" -C "$1" --strip-components=1'

fetch "$LEAN_URL" "$LEAN_SHA256" "$CACHE/lean-${LEAN_VERSION}.tar.zst"
unpack "$CACHE/lean-${LEAN_VERSION}.tar.zst" "$CACHE/lean-${LEAN_VERSION}" \
    sh -c 'tar --zstd -xf "$0" -C "$1" --strip-components=1'

# Verus needs the Rust toolchain it was built for; check.sh also uses 1.100.0.
verus_toolchain=$(sed -n 's/^channel *= *"\(.*\)"/\1/p' \
    "$CACHE/verus-${VERUS_RELEASE}/verus-x86-linux/rust-toolchain.toml" 2>/dev/null || true)
for tc in "$RUST_TOOLCHAIN" $verus_toolchain; do
    rustup toolchain list | grep -q "^$tc" || rustup toolchain install --profile minimal "$tc"
done

export PATH="$CACHE/jre-${JRE_VERSION}/bin:$PATH"
VERUS="$VERUS" LEAN="$CACHE/lean-${LEAN_VERSION}/bin/lean" TLA2TOOLS_JAR="$CACHE/tla2tools-1.7.4.jar" "$root/formal/check.sh"
