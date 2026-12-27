#!/usr/bin/env bash
# Build the two Linux x86_64 fixtures with a Debian 12 glibc baseline and Alpine.
set -euo pipefail
version=$(elixir -e 'Mix.start(); Code.require_file("mix.exs"); IO.write(Mix.Project.config()[:version])')
toolchain=$(rustc --print sysroot)
mkdir -p tmp/assets
for libc in gnu musl; do
  image=elixir:1.17-otp-27
  opts=(-v "$toolchain:/rust:ro")
  if [[ $libc == musl ]]; then
    image=rust:1.97.1-alpine
    opts=()
  fi
  docker run --rm "${opts[@]}" -v "$PWD/native/quicx_native/src:/project/src:ro" \
    -v "$PWD/native/quicx_native/Cargo.toml:/project/Cargo.toml:ro" \
    -v "$PWD/native/quicx_native/Cargo.lock:/project/Cargo.lock:ro" \
    -v "$PWD/scripts/notices.py:/notices.py:ro" -v "$PWD/tmp/assets:/out" \
    -e VERSION="$version" -e OWNER="$(id -u):$(id -g)" -w /project "$image" sh -ec '
      if [ -e /etc/alpine-release ]; then
        apk add --no-cache musl-dev perl python3
        export RUSTFLAGS="-C target-feature=-crt-static"
      else
        export PATH=/rust/bin:$PATH
      fi
      target=$(rustc -vV | awk "/^host:/ {print \$2}")
      name=libquicx_native-v$VERSION-nif-2.16-$target.so
      grep -qx "version = \"$VERSION\"" Cargo.toml
      cargo build --locked --release --target "$target"
      cp "target/$target/release/libquicx_native.so" "$name"
      python3 /notices.py "$target" > THIRD_PARTY_NOTICES.txt
      tar czf "/out/$name.tar.gz" "$name" THIRD_PARTY_NOTICES.txt
      chown "$OWNER" "/out/$name.tar.gz"
    '
done
elixir scripts/checksum.exs
