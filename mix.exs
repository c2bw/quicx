defmodule Quicx.MixProject do
  use Mix.Project

  @version "0.1.0"
  @source_url "https://github.com/c2bw/quicx"

  def project do
    [
      app: :quicx,
      quicx_targets:
        ~w(x86_64-unknown-linux-gnu aarch64-unknown-linux-gnu x86_64-unknown-linux-musl aarch64-unknown-linux-musl aarch64-apple-darwin),
      test_ignore_filters: [~r"test/support/"],
      version: @version,
      elixir: "~> 1.17",
      description:
        "QUIC client and server for Elixir: streams, datagrams, mTLS, 0-RTT and migration. Precompiled NIF backed by Quinn and rustls.",
      source_url: @source_url,
      homepage_url: @source_url,
      package: [
        licenses: ["MIT"],
        links: %{"GitHub" => @source_url, "Changelog" => "#{@source_url}/blob/main/CHANGELOG.md"},
        files:
          ~w(lib native/quicx_native/src native/quicx_native/Cargo.toml native/quicx_native/Cargo.lock mix.exs checksum-Elixir.Quicx.Native.exs README.md CHANGELOG.md LICENSE guides/operations.md guides/measurements.md examples rust-toolchain.toml)
      ],
      docs: [
        main: "readme",
        source_url: @source_url,
        source_ref: "v#{@version}",
        extras: ~w(README.md guides/operations.md guides/measurements.md CHANGELOG.md LICENSE),
        groups_for_modules: [
          "Core API": [Quicx, Quicx.Listener],
          Handles: [Quicx.Endpoint, Quicx.Connection, Quicx.Stream, Quicx.SessionStore],
          "Errors & Observability": [Quicx.Error, Quicx.Telemetry]
        ],
        groups_for_docs: [
          "Endpoints & Connections": &(&1[:group] == :endpoints),
          Streams: &(&1[:group] == :streams),
          Datagrams: &(&1[:group] == :datagrams),
          "TLS, Resumption & Migration": &(&1[:group] == :tls),
          "Events, Ownership & Lifecycle": &(&1[:group] == :lifecycle),
          "Diagnostics & Runtime": &(&1[:group] == :diagnostics)
        ]
      ],
      deps: [
        {:rustler_precompiled, "~> 0.10.1"},
        {:rustler, "~> 0.38", optional: true},
        {:telemetry, "~> 1.3"},
        {:ex_doc, "~> 0.37", only: :dev, runtime: false}
      ],
      aliases: [
        "smoke.package": "cmd bash scripts/package.sh",
        "test.interop": [
          "cmd cargo build --locked --manifest-path test/interoperability/moq/Cargo.toml",
          "test test/interoperability --include interop"
        ]
      ]
    ]
  end

  def cli, do: [preferred_envs: ["test.interop": :test]]
  def application, do: [mod: {Quicx.Application, []}, extra_applications: [:logger]]
end
