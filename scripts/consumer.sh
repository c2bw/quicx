#!/usr/bin/env bash
# Run from the checkout with one staged Hex tar and its matching assets.
set -euo pipefail
archive=$(realpath "${1:?pass the staged Hex archive}")
for image in elixir:1.17-otp-27 elixir:1.17-otp-27-alpine; do
  docker run --rm -w /project -v "$archive:/project/package.tar:ro" \
    -v "$PWD/tmp/assets:/project/tmp/assets:ro" \
    -v "$PWD/test:/project/test:ro" -v "$PWD/scripts:/project/scripts:ro" \
    -v "$PWD/examples:/project/examples:ro" "$image" sh -ec '
      if [ -e /etc/alpine-release ]; then
        apk add --no-cache bash python3 openssl
      fi
      if command -v cargo || command -v rustc; then exit 1; fi
      mix --version
      mix local.hex --force
      mix local.rebar --force
      bash scripts/package.sh package.tar
    '
done
