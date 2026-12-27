# Release checklist

For maintainers. This guide is not part of the Hex package.

`checksum-Elixir.Quicx.Native.exs` is generated and not committed. It must describe the exact binaries attached to the GitHub release. If it holds digests of local builds, every installation fails its integrity check.

## 1. Prepare

1. Set the same version in `mix.exs` and `native/quicx_native/Cargo.toml`, refresh `Cargo.lock`, and date the changelog entry. The build scripts reject mismatched versions.
2. Check that CI is green on `main`.
3. Run the **Stage release candidate** workflow. It builds all five targets, assembles the package and tests it on Debian, Alpine, ARM64 Linux and macOS. It publishes nothing.

## 2. Build the release

Push a tag that matches the version:

```sh
git tag v0.1.0
git push origin v0.1.0
```

The **Release precompiled artifacts** workflow rebuilds and tests everything, then creates a *draft* GitHub release holding the five archives, the checksum file, `SHA256SUMS` and `SOURCE`.

Review the draft and publish it. The Hex package downloads its binaries from this release, so it has to be public first. Never replace a published binary; release a new version instead.

## 3. Publish to Hex

`mix hex.publish` builds the package from your checkout, so the checkout needs the checksum file from the release:

```sh
git checkout v0.1.0
git status --short            # must be empty
rm -rf tmp/release && mkdir -p tmp/release tmp/assets
gh release download v0.1.0 --dir tmp/release
rm -f tmp/assets/*.so.tar.gz
cp tmp/release/*.so.tar.gz tmp/assets/
cp tmp/release/checksum-Elixir.Quicx.Native.exs .

mix deps.get --check-locked
mix hex.build
QUICX_REQUIRE_ALL=true elixir scripts/verify.exs quicx-0.1.0.tar
grep quicx-0.1.0.tar tmp/release/SHA256SUMS
sha256sum quicx-0.1.0.tar

QUICX_BUILD=true mix hex.publish
```

`verify.exs` fails if a target is missing or a digest differs from its archive. The two package digests should also match. If they differ, compare the package contents before going further, since another Hex version can change the archive.

## 4. Check the result

In an empty project without Rust installed, add `{:quicx, "~> 0.1.0"}` and run:

```sh
mix deps.get
mix run -e 'IO.inspect(Quicx.capabilities())'
```

## Local rehearsal

* `mix smoke.package` builds and tests the package for the current host.
* `bash scripts/linux.sh` builds the GNU and musl archives for the current architecture with Docker. Then run `mix hex.build` and `bash scripts/consumer.sh quicx-0.1.0.tar`.
* `bash scripts/arm-linux.sh` cross-builds ARM64 GNU from x86_64, and `bash scripts/arm-consumer.sh quicx-0.1.0.tar` tests it under QEMU.

These write local digests to the checksum file. Always replace it as described in step 3 before publishing.

## Security advisories

The **Security advisories** workflow checks the locked dependencies every day. Binaries bundle the Rust ones, so when it fails, update the affected crate and publish a patch release.

## Compatibility baseline

* NIF ABI 2.16, Elixir 1.17 and OTP 27. Source builds use Rust 1.97.1.
* GNU archives target glibc 2.36 (Debian 12). Alpine archives link musl dynamically. macOS archives target macOS 13 on Apple Silicon.
* Intel macOS and Windows are not supported yet. Do not advertise them.
