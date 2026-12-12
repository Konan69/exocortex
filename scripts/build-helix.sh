#!/usr/bin/env bash
set -euo pipefail

root=$(cd "$(dirname "$0")/.." && pwd)
source_dir=${1:-"$root/.helix/source"}
package="$root/.helix/embedded"
mkdir -p "$root/.helix"
if [[ ! -d "$source_dir" ]]; then
  git clone --branch v3.7.0 --depth 1 https://github.com/HelixDB/helix-db.git "$source_dir"
fi
cd "$source_dir"
test "$(git rev-parse HEAD)" = 5be60bdaa13ea8890ae35b65a0780ec8cce80dc8
if ! git apply --reverse --check "$root/scripts/helix.patch" 2>/dev/null; then
  git apply "$root/scripts/helix.patch"
fi

export RUSTUP_TOOLCHAIN=1.99.1 CARGO_PROFILE_RELEASE_OPT_LEVEL=2 CARGO_PROFILE_RELEASE_CODEGEN_UNITS=128
export CARGO_PROFILE_RELEASE_LTO=false CARGO_PROFILE_RELEASE_DEBUG=0 CARGO_PROFILE_DEV_DEBUG=0
cargo build --locked --release --lib -p helixdb-uniffi --features db/sequential-vector-scan --jobs 4
cargo build --locked --manifest-path bindings/uniffi-bindgen/Cargo.toml --no-default-features \
  --features node --bin helixdb-uniffi-bindgen-node --jobs 2
library=target/release/libhelixdb_uniffi.so
bindings/uniffi-bindgen/target/debug/helixdb-uniffi-bindgen-node generate "$library" \
  --manifest-path bindings/uniffi/Cargo.toml --out-dir "$package" \
  --package-name @helix-db/helix-db-embedded --node-engine '>=20.0.0' --bundled-prebuilds
install -Dm755 "$library" "$package/prebuilds/linux-x64-gnu/libhelixdb_uniffi.so"
bun bindings/uniffi/scripts/finalize-node-package.mjs "$package"
bun install --cwd "$package" --ignore-scripts
printf 'HELIXDB_EMBEDDED_NODE_PACKAGE=%s/index.js\n' "$package"
