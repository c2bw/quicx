#!/usr/bin/env bash
# Optional Debian x86_64 cross-build. Install the Rust ARM64 standard library first.
set -euo pipefail
version=$(elixir -e 'Mix.start(); Code.require_file("mix.exs"); IO.write(Mix.Project.config()[:version])')
mkdir -p tmp/assets
docker run --rm -v "$(rustc --print sysroot):/rust:ro" \
  -v "$PWD/native/quicx_native/src:/project/src:ro" \
  -v "$PWD/native/quicx_native/Cargo.toml:/project/Cargo.toml:ro" \
  -v "$PWD/native/quicx_native/Cargo.lock:/project/Cargo.lock:ro" \
  -v "$PWD/scripts/notices.py:/notices.py:ro" -v "$PWD/tmp/assets:/out" \
  -e OWNER="$(id -u):$(id -g)" -e VERSION="$version" -w /project elixir:1.17-otp-27 bash -ec '
    apt-get update -qq
    apt-get install -y --no-install-recommends gcc-aarch64-linux-gnu libc6-dev-arm64-cross
    export PATH=/rust/bin:$PATH CARGO_TARGET_AARCH64_UNKNOWN_LINUX_GNU_LINKER=aarch64-linux-gnu-gcc
    target=aarch64-unknown-linux-gnu
    grep -qx "version = \"$VERSION\"" Cargo.toml
    cargo build --locked --release --target "$target"
    name=libquicx_native-v$VERSION-nif-2.16-$target.so
    cp target/$target/release/libquicx_native.so "$name"
    python3 /notices.py "$target" >THIRD_PARTY_NOTICES.txt
    tar czf "/out/$name.tar.gz" "$name" THIRD_PARTY_NOTICES.txt
    chown "$OWNER" "/out/$name.tar.gz"
  '
elixir scripts/checksum.exs
