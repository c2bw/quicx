#!/usr/bin/env bash
set -euo pipefail
version=$(elixir -e 'Mix.start(); Code.require_file("mix.exs"); IO.write(Mix.Project.config()[:version])')
target=${1:-$(rustc -vV | awk '/^host:/ {print $2}')}
ext=so
[[ $target != *apple* ]] || ext=dylib
name=libquicx_native-v$version-nif-2.16-$target.so
mkdir -p tmp/assets
cd native/quicx_native
grep -qx "version = \"$version\"" Cargo.toml
if [[ $# == 0 ]]; then
 cargo build --locked --release
 src=target/release
else
 cargo build --locked --release --target "$target"
 src=target/$target/release
fi
python3 ../../scripts/notices.py "$target" > ../../tmp/THIRD_PARTY_NOTICES.txt
cp "$src/libquicx_native.$ext" "../../tmp/$name"
cd ../../tmp
tar czf "assets/$name.tar.gz" "$name" THIRD_PARTY_NOTICES.txt
