#!/usr/bin/env bash
# Exercise the packaged optional dependency path without precompiled loading.
set -euo pipefail
archive=$(realpath "${1:?pass the staged Hex archive}")
root=$PWD
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
cd "$work"
mkdir quicx
tar xfO "$archive" contents.tar.gz | tar xz -C quicx
cat > mix.exs <<'MIX'
defmodule SourceConsumer.MixProject do
  use Mix.Project
  def project do
    [app: :source_consumer, version: "0.1.0",
     deps: [{:quicx, path: "quicx"}, {:rustler, "~> 0.38", runtime: false}]]
  end
end
MIX
export QUICX_BUILD=true
export QUICX_ARTIFACT_URL=http://127.0.0.1:1/
mix deps.get
mix run "$root/scripts/smoke.exs"
