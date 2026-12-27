#!/usr/bin/env bash
set -euo pipefail
unset QUICX_BUILD RUSTLER_PRECOMPILED_FORCE_BUILD_ALL
root=$PWD
if [[ $# == 0 ]]; then
 bash scripts/artifact.sh
 elixir scripts/checksum.exs
 mix hex.build
 archive=$PWD/quicx-$(elixir -e 'Mix.start(); Code.require_file("mix.exs"); IO.write(Mix.Project.config()[:version])').tar
else
 archive=$(realpath "$1")
fi
work=$(mktemp -d)
trap 'if [[ -n ${server:-} ]]; then kill "$server"; fi; rm -rf "$work"' EXIT
mkdir "$work/assets"
cp tmp/assets/*.so.tar.gz "$work/assets/"
python3 -u -m http.server 0 --bind 127.0.0.1 --directory "$work/assets" >"$work/http" 2>&1 &
server=$!
cd "$work"
mkdir quicx
tar xfO "$archive" contents.tar.gz | tar xz -C quicx
cat > mix.exs <<'MIX'
defmodule Consumer.MixProject do
 use Mix.Project
 def project, do: [app: :consumer, version: "0.1.0", deps: [{:quicx, path: "quicx"}]]
end
MIX
export RUSTLER_PRECOMPILED_GLOBAL_CACHE_PATH=$PWD/cache
PATH="$(elixir -e 'IO.write(Path.dirname(:code.which(Mix) |> to_string()) |> Path.join("../../../bin") |> Path.expand())'):$(erl -noshell -eval 'io:format("~s/bin",[code:root_dir()]),halt().'):/usr/bin:/bin"
if command -v cargo || command -v rustc; then exit 1; fi
# The server can take a while to start.
port=
for _ in {1..150}; do
 port=$(awk 'NR==1 {print $6}' http)
 if [[ -n $port ]]; then break; fi
 sleep 0.2
done
if [[ -z $port ]]; then echo 'The download server did not start' >&2; exit 1; fi
export QUICX_ARTIFACT_URL=http://127.0.0.1:$port/
mix deps.get
mix run -e 'true = Quicx.version() == Application.spec(:quicx,:vsn) |> to_string()'
grep 'GET .*tar.gz.*200' http
# Only corrupt the temporary copy. Check a fresh download separately from cache reuse.
for asset in assets/*.tar.gz; do echo bad >> "$asset"; done
if RUSTLER_PRECOMPILED_GLOBAL_CACHE_PATH=$PWD/fresh mix deps.compile quicx --force >log 2>&1; then exit 1; fi
grep -q 'integrity check failed' log
echo 'Corrupt download rejected'
kill "$server"
server=
mix deps.compile quicx --force
if [[ -f "$root/scripts/smoke.exs" ]]; then mix run "$root/scripts/smoke.exs"; fi
mix run -r "$root/test/test_helper.exs" -r "$root/test/integration/*_test.exs" -e ":ok"
find cache -name '*.tar.gz' -exec sh -c 'echo bad >> "$1"' _ {} \;
if mix deps.compile quicx --force >log 2>&1; then exit 1; fi
grep -q 'integrity check failed' log
echo 'Corrupt cache rejected'
if TARGET_ARCH=s390x mix deps.compile quicx --force >log 2>&1; then exit 1; fi
grep -q 'not available for this target' log
echo 'Unsupported target rejected'
