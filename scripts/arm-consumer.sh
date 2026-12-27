#!/usr/bin/env bash
# Run the ARM64 VM and native libraries under user-mode QEMU. The surrounding
# shell and compiler helpers are x86_64. No host binfmt registration is needed.
set -euo pipefail
archive=$(realpath "${1:?pass the staged Hex archive}")
work=$(mktemp -d)
trap 'if [[ -n ${image_id:-} ]]; then docker rm "$image_id" >/dev/null; fi; rm -rf "$work"' EXIT
base=elixir:1.17-otp-27
docker pull --platform linux/arm64 "$base-slim"
image_id=$(docker create --platform linux/arm64 "$base-slim")
docker export "$image_id" | tar x --no-same-owner -C "$work" usr/lib usr/local/lib/erlang lib
cat >"$work/launch" <<'LAUNCH'
#!/bin/sh
exec /usr/bin/qemu-aarch64-static -L /arm "/arm/usr/local/lib/erlang/erts-"*/bin/beam.smp -S 1:1 -JMsingle true "$@"
LAUNCH
chmod +x "$work/launch"
docker run --rm -w /project -v "$work:/arm:ro" -v "$archive:/project/package.tar:ro" \
  -v "$PWD/tmp/assets:/project/tmp/assets:ro" -v "$PWD/test:/project/test:ro" \
  -v "$PWD/scripts:/project/scripts:ro" -v "$PWD/examples:/project/examples:ro" \
  "$base" bash -ec '
    apt-get update -qq
    apt-get install -y --no-install-recommends qemu-user-static
    mix local.hex --force
    mix local.rebar --force
    beam=$(echo /usr/local/lib/erlang/erts-*/bin/beam.smp)
    test -x "/arm/$beam"
    cp /arm/launch "$beam"
    bash scripts/package.sh package.tar
  '
