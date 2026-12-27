# Quicx

QUIC for Elixir: encrypted, multiplexed streams and unreliable datagrams over UDP, with OTP-style ownership and backpressure.

Quicx wraps the Rust [Quinn](https://github.com/quinn-rs/quinn) and [rustls](https://github.com/rustls/rustls) libraries in a precompiled NIF, so most users need no Rust toolchain. Network I/O runs on its own threads, never on BEAM schedulers.

Quicx is a transport. HTTP/3, WebTransport and MoQ belong in libraries built on top of it.

## Installation

```elixir
def deps do
  [
    {:quicx, "~> 0.1.0"}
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

QUIC always uses TLS, and both sides must agree on an application protocol name (`:alpn`).

### Server

Implement `Quicx.Listener` and add it to your supervision tree. Each connection runs in its own process. When the callback returns, finished streams are delivered and the connection closes.

```elixir
defmodule MyApp.EchoHandler do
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
   name: MyApp.QuicListener,
   port: 4433,
   handler: MyApp.EchoHandler,
   transport: [certfile: "cert.pem", keyfile: "key.pem", alpn: ["echo/1"]]}
]
```

This handler serves one stream at a time. Start a task per stream, or use active mode, to serve them concurrently.

### Client

```elixir
{:ok, conn} = Quicx.connect("localhost", 4433, cacertfile: "ca.pem", alpn: ["echo/1"])
{:ok, stream} = Quicx.open_stream(conn, :bidi)

:ok = Quicx.send(stream, ["Hello ", "QUIC!"], fin: true)
{:ok, "Hello QUIC!"} = Quicx.recv(stream, 0)
:eof = Quicx.recv(stream, 0)

:ok = Quicx.close(conn)
```

`recv/2` returns the next available chunk, so longer messages can arrive in several pieces. Closing a connection discards data the peer has not received yet, so call `Quicx.drain(conn)` first if you sent something without waiting for a reply. Leave out `:cacertfile` to use the system's trusted roots.

## Features

* **Streams:** bidirectional and unidirectional, with priorities, `iodata` writes, resets, delivery confirmation, and exact byte counts when a write only partly succeeds.
* **Datagrams:** unreliable messages (RFC 9221) with bounded queues.
* **Backpressure:** passive reads by default, or credit-based active mode for processes that prefer messages.
* **TLS 1.3:** verification on by default, mutual TLS, certificates per hostname, certificate pinning and live certificate reload.
* **Fast reconnects:** session resumption, 0-RTT early data and client connection migration.
* **Resilient listener:** concurrent handshakes with a deadline, a bounded backlog, address validation under load, connection limits, and graceful shutdown.
* **Tuning and visibility:** CUBIC, BBR or NewReno, connection and handshake statistics, `:telemetry` events, QLOG traces and Wireshark key logs.

## Common tasks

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
:ok = Quicx.Listener.reload_certs(MyApp.QuicListener, certfile: "new.pem", keyfile: "new.key")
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
* It is tested against [aioquic](https://github.com/aiortc/aioquic) and MoQ Lite as independent peers, and under simulated loss and reordering. Long soak tests and wide-area performance have not been measured. See the [measurements](guides/measurements.md).
* There are no precompiled binaries for Windows or Intel Macs.
* Hot code upgrades of the native library are not supported. Restart the VM to upgrade.

## Building from source

You need Rust 1.97.1, a C compiler, Make and Perl. Add Rustler and set `QUICX_BUILD=true` when compiling:

```elixir
{:quicx, "~> 0.1.0"},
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
