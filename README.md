# Quicx

[![Hex version](https://img.shields.io/hexpm/v/quicx.svg)](https://hex.pm/packages/quicx)
[![Documentation](https://img.shields.io/badge/hex-docs-blue.svg)](https://hexdocs.pm/quicx)

QUIC for Elixir that feels like OTP: supervised listeners, connections owned by processes, and built-in backpressure.

```elixir
{:ok, conn} = Quicx.connect("example.com", 4433, alpn: ["my-app/1"])
{:ok, stream} = Quicx.open_stream(conn, :bidi)

:ok = Quicx.send(stream, "Hello QUIC!", fin: true)
{:ok, reply} = Quicx.recv(stream, 0)
```

QUIC gives you many independent streams over one encrypted connection, so a lost packet on one never holds up the others. It also carries unreliable datagrams, and a connection can move to another network without starting over.

Quicx wraps the Rust libraries [Quinn](https://github.com/quinn-rs/quinn) and [rustls](https://github.com/rustls/rustls) in a precompiled NIF, so most users need no Rust toolchain. Network I/O runs on its own threads, never on BEAM schedulers.

Quicx is a transport. HTTP/3, WebTransport and MoQ belong in libraries built on top of it.

## Features

* **Streams:** bidirectional and unidirectional, with priorities, `iodata` writes, resets, delivery confirmation, and exact byte counts when a write only partly succeeds.
* **Datagrams:** unreliable messages (RFC 9221) with bounded queues.
* **Backpressure:** passive reads by default, or credit-based active mode for processes that prefer messages.
* **TLS 1.3:** verification on by default, mutual TLS, certificates per hostname, certificate pinning and live certificate reload.
* **Fast reconnects:** session resumption, 0-RTT early data and client connection migration.
* **Resilient listener:** concurrent handshakes with a deadline, a bounded backlog, address validation under load, connection limits, and graceful shutdown.
* **Tuning and visibility:** CUBIC, BBR or NewReno, connection and handshake statistics, `:telemetry` events, QLOG traces and Wireshark key logs.

## Installation

```elixir
def deps do
  [
    {:quicx, "~> 0.1.2"}
  ]
end
```

Requires Elixir 1.17+ and OTP 27+. Precompiled binaries are checksum-verified at compile time and available for:

| Platform | Target | Baseline |
| --- | --- | --- |
| Linux x86_64 | `x86_64-unknown-linux-gnu` | glibc 2.36 (Debian 12) |
| Linux ARM64 | `aarch64-unknown-linux-gnu` | glibc 2.36 (Debian 12) |
| Alpine x86_64 | `x86_64-unknown-linux-musl` | musl |
| Alpine ARM64 | `aarch64-unknown-linux-musl` | musl |
| macOS Apple Silicon | `aarch64-apple-darwin` | macOS 13 |

On other platforms, [build from source](#building-from-source).

## Quick start

This is a complete echo server and client that you can paste into `iex -S mix`.

QUIC always uses TLS, so create a certificate for local use first:

```sh
cat > cert.cnf <<END
[req]
distinguished_name = dn
x509_extensions = ext
[dn]
[ext]
subjectAltName = DNS:localhost
basicConstraints = critical, CA:FALSE
END

openssl req -x509 -config cert.cnf -newkey ec \
  -pkeyopt ec_paramgen_curve:prime256v1 -pkeyopt ec_param_enc:named_curve \
  -nodes -days 30 -subj "/CN=localhost" -keyout key.pem -out cert.pem
```

### Server

Each connection gets its own process, which runs your `handle_connection/2`:

```elixir
defmodule EchoHandler do
  @behaviour Quicx.Listener

  @impl true
  def handle_connection(conn, arg) do
    case Quicx.accept_stream(conn, :infinity) do
      {:ok, stream} ->
        echo(stream)
        handle_connection(conn, arg)

      {:error, _closed} ->
        :ok
    end
  end

  defp echo(stream) do
    case Quicx.recv(stream, 0) do
      {:ok, data} -> with :ok <- Quicx.send(stream, data), do: echo(stream)
      :eof -> Quicx.finish(stream)
      {:error, reason} -> {:error, reason}
    end
  end
end

children = [
  {Quicx.Listener,
   name: EchoListener,
   port: 4433,
   handler: EchoHandler,
   transport: [certfile: "cert.pem", keyfile: "key.pem", alpn: ["echo/1"]]}
]

{:ok, _} = Supervisor.start_link(children, strategy: :one_for_one)
```

In an application, add the listener to your own supervision tree. When it stops, for example during a deploy, handlers get time to finish what they are doing.

### Client

```elixir
{:ok, conn} = Quicx.connect("localhost", 4433, cacertfile: "cert.pem", alpn: ["echo/1"])
{:ok, stream} = Quicx.open_stream(conn, :bidi)

:ok = Quicx.send(stream, ["Hello ", "QUIC!"], fin: true)
{:ok, "Hello QUIC!"} = Quicx.recv(stream, 0)
:eof = Quicx.recv(stream, 0)

:ok = Quicx.close(conn)
```

Good to know:

* `:alpn` names your application protocol. Both sides must have one in common.
* Without `:cacertfile`, clients trust the system's root certificates.
* `recv/2` returns the next available chunk, so a long message can arrive in several pieces.
* Closing a connection discards data the peer has not received. Call `Quicx.drain(conn)` first if you sent something without waiting for a reply.

## Common tasks

**Serve streams concurrently.** The handler above takes one stream at a time. To serve up to 16 per connection, run its loop in several processes:

```elixir
def handle_connection(conn, _arg) do
  1..16
  |> Task.async_stream(fn _ -> serve(conn) end, max_concurrency: 16, timeout: :infinity)
  |> Stream.run()
end

defp serve(conn) do
  with {:ok, stream} <- Quicx.accept_stream(conn, :infinity) do
    echo(stream)
    serve(conn)
  end
end
```

**Receive messages instead of polling.** Credits limit how much can reach the mailbox:

```elixir
:ok = Quicx.setopts(conn, active_streams: 8, notify_close: true)

receive do
  {:quicx, ^conn, {:stream, stream}} -> handle_stream(stream)
  {:quicx, ^conn, :streams_passive} -> Quicx.setopts(conn, active_streams: 8)
  {:quicx, ^conn, {:closed, reason}} -> handle_closed(reason)
end
```

**Send a datagram:**

```elixir
:ok = Quicx.send_datagram(conn, "ping")
{:ok, reply} = Quicx.recv_datagram(conn)
```

**Rotate certificates** without dropping connections:

```elixir
:ok = Quicx.Listener.reload_certs(EchoListener, certfile: "new.pem", keyfile: "new.key")
```

**Reconnect with 0-RTT.** Early data can be replayed by an attacker, so only send idempotent requests. The listener needs `early_data: true`:

```elixir
{:ok, store} = Quicx.new_session_store()
opts = [cacertfile: "ca.pem", alpn: ["echo/1"], session_store: store]

{:ok, conn, early?} = Quicx.connect_0rtt("localhost", 4433, opts)
{:ok, accepted?} = Quicx.wait_handshake(conn)
```

The [operations guide](guides/operations.md) covers every option, ownership rules, limits, and error handling.

## Status and limitations

* Quicx is a young 0.x library, and minor releases may change the API. Changes are listed in the [changelog](CHANGELOG.md).
* It is tested against [aioquic](https://github.com/aiortc/aioquic) and MoQ Lite as independent peers, and under simulated loss and reordering. Five-hour soak tests on x86_64 Linux, ARM64 Linux and macOS finished without a failed operation, though memory rose slowly on macOS. Longer runs and wide-area performance have not been measured. See the [measurements](guides/measurements.md).
* There are no precompiled binaries for Windows or Intel Macs.
* Hot code upgrades of the native library are not supported. Restart the VM to upgrade.

## Building from source

You need Rust 1.97.1, a C compiler, Make and Perl. Add Rustler and set `QUICX_BUILD=true` when compiling:

```elixir
{:quicx, "~> 0.1.2"},
{:rustler, "~> 0.38", runtime: false}
```

## Contributing

```sh
export QUICX_BUILD=true
mix deps.get
mix test

# Interoperability tests against aioquic and MoQ Lite
python3 -m venv tmp/venv
tmp/venv/bin/pip install aioquic==1.10.0
mix test.interop
```

Maintainers: see the [release checklist](https://github.com/c2bw/quicx/blob/main/guides/release.md).

## License

Quicx is released under the [MIT license](LICENSE). Each precompiled archive includes `THIRD_PARTY_NOTICES.txt` for its bundled dependencies.
