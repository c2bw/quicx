# Operations

## Listening

Listeners bind `ip: "0.0.0.0"` by default. Use `"127.0.0.1"` for local-only services, or an IPv6 literal (`"::1"`, `"::"`) for an IPv6 socket. Port zero selects an ephemeral port. Both sides require `:alpn`, a list of 1–32 binary protocol names, each 1–255 bytes.

Handshakes start as soon as a client's first packet arrives and run concurrently, whether or not a process is waiting in `accept/2`. Completed connections wait in a backlog until they are accepted. As with a TCP backlog, a client can therefore finish connecting before the server accepts it. An `accept/2` timeout only ends the wait, and never aborts a handshake.

Three listen options bound this work:

* `handshake_timeout` drops clients that stall.
* `max_pending_handshakes` caps handshakes in progress plus connections waiting to be accepted. Further attempts are refused, which clients see as `{:error, :transport}`.
* `retry` controls address validation. With `:auto`, clients must prove they own their address once half of the backlog is in use, which stops floods from spoofed addresses. `:always` adds a round trip to every new connection from an unknown address. `:never` turns validation off.

A failed handshake, such as a rejected client certificate, makes one `accept/2` call return an error such as `{:error, {:tls, :unknown_ca}}`. Keep accepting after such errors, but stop on `{:error, :closed}`, which means the listener itself is gone. `Quicx.Listener` does this for you, and stops with `:endpoint_closed` so its supervisor can start a fresh one.

Listeners under the same supervisor need different names or ports, because the child ID is the `:name`, or else derived from the port.

`stats/1` on a listener, or `Quicx.Listener.stats/1`, counts completed, failed, timed out, refused and retried handshakes. `Quicx.Listener` adds `connections`, the number of handlers running now, to compare with `:max_connections`. It also emits all of these as a `[:quicx, :listener, :stats]` telemetry event every 10 seconds (`:stats_interval`). Rising `refused` or `retried` counts mean the backlog is filling up, from an attack or because connections are not accepted fast enough.

## Connecting

`connect/3` creates a UDP socket per connection. `open_client/1` with `connect/4` shares one socket between connections. Hosts can be names, numeric addresses or address tuples such as `{127, 0, 0, 1}`. `:ip` options accept tuples too. When a name resolves to IPv4 and IPv6 addresses, Quicx starts with the one your system prefers and adds one of the other kind every 250 ms until one answers. Names for the local machine, such as `localhost`, start with IPv4.

`migrate/2` moves a standalone client connection, or a shared client endpoint and all its connections, to a new local socket without interrupting streams. A socket can only move within IPv4 or within IPv6. Anything else returns `{:error, :address_family}`. Servers follow clients whose address changes automatically.

`sockname/1` returns the local bind address, which can be a wildcard, and `peername/1` the remote address.

## TLS

Quicx uses TLS 1.3 only, with AWS-LC as its cryptography provider. Handshake errors never include peer text, passwords or key data.

### Verifying servers

Clients verify the certificate chain and hostname by default, using the system's trusted roots. Changes to those roots can take a minute to be noticed.

* `:cacertfile` or `:cacerts` (PEM binary) replaces the system roots.
* `:server_name` sets the expected name when it differs from the host, for example when connecting to an IP address.
* `:verify_cert_hashes` pins 32-byte SHA-256 digests of the server's DER certificate instead of checking a chain, hostname or expiry. It suits self-signed WebTransport and MoQ servers.
* `verify: :none` turns verification off. Use it only for local development.

### Server certificates

Pass an unencrypted PEM key and certificate chain as `:certfile`/`:keyfile` or in memory as `:cert`/`:key`. Add certificates for other hostnames with `sni_certs: [{host, [certfile: ..., keyfile: ...]}]`. Hostnames match exactly, ignoring case.

`Quicx.reload_certs/2` and `Quicx.Listener.reload_certs/2` replace all of a listener's certificates for new connections. Existing connections carry on.

### Client certificates (mTLS)

Set `verify_client: :required` or `:optional` on the listener, with `:cacertfile` or `:cacerts`. Clients present `:certfile`/`:cert` and `:keyfile`/`:key`. Read what a peer presented with `peercert/1` and `peercerts/1`.

`connect/3` can succeed before the server has checked the client certificate. A rejected client then sees its connection close with `{:tls, alert}`, for example `{:tls, :certificate_required}`.

### Session resumption and 0-RTT

Create a `Quicx.new_session_store/1` on the client and pass it as `:session_store` to resume sessions. The store keeps sessions for different trust settings and client certificates apart, based on the contents of the files, so a rotated `:cacertfile` takes effect on the next connection. The same goes for the system's trusted roots, whose changes can take a minute to be noticed.

To send data before the handshake completes, also set `early_data: true` on the listener, connect with `connect_0rtt/3,4` and accept with `accept_0rtt/2`. Session tickets are single-use.

* **Early data can be replayed.** Never use it for operations that are unsafe to repeat.
* `wait_handshake/2` returns whether the server accepted early data. If not, streams opened early fail with `{:error, :zero_rtt_rejected}`, and new streams work normally.
* On a listener that verifies clients, whether `:required` or `:optional`, `accept_0rtt/2` waits for the handshake, so your code never runs before the client's certificate has been checked. Early data is still delivered, after that point.

### Exporting key material

`export_keying_material/4` derives bytes that both ends of a connection share and nobody else can compute (RFC 8446, section 7.5). Protocols use it to tie a login or token to one connection:

```elixir
{:ok, key} = Quicx.export_keying_material(conn, "EXPORTER-my-app", "", 32)
```

## Settings and limits

Options are keyword lists. Unknown or repeated keys fail validation. These settings apply to listen and connect unless noted.

| Option | Default | Meaning |
| --- | ---: | --- |
| timeout | 5,000 | Creation deadline in ms, including DNS and TLS configuration |
| max_streams | 128 | How many streams of each type the peer may have open at once, 0 to 65,535 |
| max_uni_streams | `max_streams` | The same limit for unidirectional streams only |
| max_bidi_streams | `max_streams` | The same limit for bidirectional streams only |
| stream_window | 1,250,000 | Per-stream receive credit in bytes, 1 KiB to 64 MiB |
| connection_window | 4,194,304 | Aggregate receive window and send window in bytes, 1 KiB to 256 MiB |
| max_idle_timeout | 30,000 | Transport idle timeout in ms (`0..4_294_967_295` or `:infinity`) |
| keep_alive_interval | `nil` | Optional periodic PING interval in ms (`100..4_294_967_295`) to keep idle connections alive |
| congestion_control | `:cubic` | Congestion controller (`:cubic`, `:bbr`, or `:new_reno`) |
| padding | `nil` | Send every packet with application data at this size, 1,200 to 1,452 bytes. See [below](#packet-padding) |
| keylog | `nil` | Optional TLS key logging for Wireshark (`true` uses `SSLKEYLOGFILE`, or a file path string) |
| qlog | `nil` | Directory for per-connection [QLOG files](#qlog) |
| qlog_max_bytes | 10,485,760 | Size limit per QLOG file, 1 KiB to 1 TiB |
| qlog_max_files | 100 | Stop starting logs once the directory holds this many `.sqlog` files, 1 to 100,000 |
| early_data | `false` | Enable stateful 0-RTT early data on a listener or client |
| handshake_timeout | 10,000 | Listen only: ms allowed for each incoming handshake |
| max_pending_handshakes | 1,024 | Listen only: handshakes in progress plus connections not yet accepted, 1 to 65,536 |
| retry | `:auto` | Listen only: address validation (`:auto`, `:always` or `:never`) |
| session_store | `nil` | Optional `Quicx.SessionStore` for client TLS 1.3 resumption and 0-RTT |
| chunk_size | 65,536 | Receive cap in bytes, 1 to 65,536 |
| datagrams | true | Local datagram support |
| datagram_buffer | 262,144 | Bytes per datagram queue including overhead, 1 to 16 MiB |
| recbuf, sndbuf | 2,097,152 | UDP socket buffers in bytes, 1 KiB to 256 MiB. See [below](#socket-buffers) |
| exit_code | 0 | Application code the peer sees if a connection's owner exits, or loses its handle, without closing it |

A stream can receive at most one `stream_window` per round trip, and a connection one `connection_window`. The defaults allow about 12 MB/s per stream at 100 ms. Raise both windows on the receiving side for faster or more distant links. Memory held for a peer whose data is not being read is bounded by `connection_window` per connection.

### Socket buffers

A UDP socket drops packets that arrive while its buffer is full, which slows connections down. Operating systems cap the sizes programs may ask for, without reporting an error. On Linux the caps are `net.core.rmem_max` and `net.core.wmem_max`. Many systems set them to 212,992 bytes, so raise them on busy servers:

```sh
sysctl -w net.core.rmem_max=4194304 net.core.wmem_max=4194304
```

Each socket has its own buffers, and a listener or shared client endpoint has one socket. `connect/4` uses the sizes given to `open_client/1`.

Timeouts accept 0 through 4,294,967,295 milliseconds or `:infinity`. A zero timeout polls for readiness. Readiness wins when I/O and the timer are both ready. The native operation owns its timer. The synchronous caller consumes its sole terminal reply without a second BEAM timeout that could leave a late result. These are cooperative deadlines, not hard real-time guarantees. A timeout does not override transport idle limits.

### Packet padding

Encryption hides what a stream carries, but not how much. `padding` gives all packets the same length:

```elixir
Quicx.Listener.start_link(port: 853, handler: MyDoq, transport: [padding: 1200, alpn: ["doq"], ...])
```

Every UDP datagram sent after the handshake then has a payload of exactly this many bytes, including retransmissions, ACKs and closes. The padding is made of QUIC PADDING frames, which the peer's transport discards, so applications on both sides see the same stream bytes as without it. This suits DNS over QUIC ([RFC 9250, section 5.4](https://www.rfc-editor.org/rfc/rfc9250#section-5.4)), where a response must not carry EDNS padding if its query had no EDNS.

* **Direction:** each side only pads what it sends. Set the option on both to cover both directions.
* **Choosing a size:** every QUIC path carries 1,200 bytes. Larger sizes are more efficient for bulk data, but they also apply to the handshake, so connections fail on paths that cannot carry them. MTU discovery is off while padding is on.
* **Packets that cannot reach the size:** if the peer accepts only smaller datagrams, they are padded to its limit.
* **Address changes:** when a client moves to a new address, the packets that check the old and new paths can be 1,200 bytes even if you chose a larger size. They carry no application data.
* **Long messages** take several datagrams, so their number still shows the approximate length.
* **Coalescing:** the size applies to the whole datagram. Streams written together can share one, and it is padded once. Handshake packets in front of application data count towards it. Datagrams with only handshake packets are not padded further.
* **Application datagrams** (`send_datagram/2`) are padded too, and cannot be larger than the size allows.
* **Cost:** ACKs take a full datagram as well. Padding counts towards congestion control, pacing and the limit on sending to unverified addresses. As without padding, packets that only carry ACKs do not hold back other data.

Padding does not hide timing, the number of packets, or who is talking.

### Runtime and capacity

All connections share one native runtime. Override its defaults in the application configuration before starting `:quicx`:

```elixir
config :quicx,
  # Network threads, 1 to 256
  workers: 4,
  # Threads that read certificates and prepare TLS, 1 to 512
  max_blocking_threads: 8,
  # Threads for name lookups, 1 to 512
  max_dns_lookups: 32
```

Waiting costs no shared capacity. Any number of processes can wait in `recv/3`, `accept_stream/2` or a blocked `send/3` without affecting other connections, so a peer that goes quiet or stops reading only holds up its own streams. When all TLS or lookup threads are in use, further `connect` calls wait their turn within their timeout. Numeric addresses skip lookups.

What a peer can make you hold is limited per connection, so limit the number of connections too (`:max_connections` on `Quicx.Listener`):

* `max_uni_streams` and `max_bidi_streams` cap its open streams of each type, and with them the processes you start for them.
* `connection_window` caps unread data you have received, and separately the unacknowledged data you are sending.
* A blocked write keeps up to 64 KiB more, plus a reference to your own binary.
* Receive buffers are reused within a connection and keep the size they grew to until it closes. After many large streams this can hold a few megabytes per connection at the default limits. Lower `max_streams` to reduce it.

`send/3` takes `iodata()` of any size. Metadata queries such as `sockname/1`, `peername/1` and `stats/1` run directly in the NIF.

## Ownership and delivery

The caller that creates or accepts a handle owns it. Listeners, client endpoints and connections stay open until you close them or their owner exits, whether or not your code still uses the handle. A long-lived process that opens connections should therefore close each one. Connections that end by themselves need no close.

Streams are different, because an unfinished stream must not leave its peer waiting:

> #### Finish or reset every stream {: .warning}
>
> If a process exits or drops the handle of an unfinished stream, the stream is reset with code 0. The peer sees `{:reset, 0}` rather than a clean end, and data it has not received yet is discarded. Garbage collection can happen as soon as your code stops using the handle, so use `finish/1` or `reset/2` explicitly.
>
> A finished stream is still delivered after its process exits, as long as its connection stays open. A task can therefore send with `fin: true` and exit.

Only the owner may read payloads, change demand or transfer the handle. Other local processes with a handle may submit writes, close, or open and accept streams. These capabilities permit acceptor pools and duplex workers. Share handles only with trusted processes. A transfer requires a live local PID. The new monitor is installed before releasing the old one. Armed delivery or a read or write in progress makes transfer return `{:error, :busy}`. Outstanding accepts and opens still belong to their submitter. Messages already delivered stay in the old mailbox. Disable active delivery and drain those events before handoff.

```elixir
:ok = Quicx.setopts(stream, active: :once)
receive do
  {:quicx, ^stream, {:data, bytes}} -> consume(bytes)
  {:quicx, ^stream, :finished} -> :eof
  {:quicx, ^stream, {:reset, code}} -> {:error, {:reset, code}}
  {:quicx, ^stream, {:error, reason}} -> {:error, reason}
end
```

Start passive. Each stream chunk or connection `{:datagram, binary}` consumes one credit under `active: :once | 1..65_535`, followed by `{:quicx, handle, :passive}`. On a connection, `active_streams: :once | 1..65_535` independently delivers incoming streams as `{:quicx, conn, {:stream, stream}}` (owned by the connection owner) followed by `{:quicx, conn, :streams_passive}`, and `notify_close: true` delivers a single-shot `{:quicx, conn, {:closed, close_info}}` when the connection closes. Rearm after `:passive` or `:streams_passive`. FIN, reset and errors terminate demand without consuming credit. If the last payload exhausted credit, read or rearm to observe FIN. `setopts/2` accepts several options in one call. Setting `active: false`, `active_streams: false`, or `notify_close: false` cancels delivery. Disarm active delivery and close notifications before transferring ownership with `controlling_process/2`. Local close may silently stop active payload delivery. Avoid concurrent passive and active reads (and avoid passive `accept_stream/2` while `active_streams` is armed). One reader and one writer can run at a time per stream. Competing operations return `:busy`.

### When the peer stops reading

A peer that no longer wants your data calls `stop_sending/2`. Writes then fail with `{:stopped, code}`. To find out while you are not writing, for example to cancel work on a reply, ask for a message:

```elixir
:ok = Quicx.setopts(stream, notify_stop: true)
receive do
  {:quicx, ^stream, {:stopped, code}} -> cancel(code)
end
```

* The message arrives once, whether the peer stops before, during or after a write. It also arrives if everything was already delivered, when `wait_delivered/2` returns `:ok`.
* Turn it on before you finish the stream. A stop that arrived earlier is still reported, unless everything had been delivered by then.
* There is no message if the stream or connection closes first. Use `notify_close` for that.
* The stream stays open while this is on, even if you drop its handle. Close it, turn this off, or let its owner exit when you no longer need it. Turn it off before `controlling_process/2`.
* A peer may not send this once it has received everything. Quicx does, unless the application has already read to the end.

### When owners exit

A stream owner's death resets its stream, unless it was finished, and stops receiving without closing siblings. A connection owner's death closes the connection and its streams at once. Closing a listener closes its sessions. The supervised listener defaults to four acceptors, 1,024 handlers, `early_data: false`, a 5,000 ms `drain_timeout` and a 3,000 ms `shutdown_timeout`. After a handler returns, the listener waits up to `drain_timeout` for its finished streams to be delivered, then closes the connection. After a crash it closes at once. Handlers run as temporary tasks. Acceptor exits trigger replacement. If the endpoint itself is gone, the listener stops with `:endpoint_closed`. When `max_connections` is reached, excess connections are closed and `[:quicx, :listener, :rejected]` is emitted.

### Stopping and close codes

When its supervisor stops a listener, for example during a deploy, it refuses new clients and gives handlers up to `shutdown_timeout` to return. During that time `accept_stream/2` returns `{:error, :closed}` in handlers, and connections with `active_streams` receive `{:quicx, conn, {:error, :closed}}`. A handler that serves streams in a loop therefore finishes its current one and returns. Handlers that are still running at the deadline are killed. Handlers that never accept streams, such as datagram loops, always take the full `shutdown_timeout`.

Listeners you run with `listen/2` can do the same with `stop_accepting/3`. Wait for your handlers after that, then call `close/3` on the listener.

`Quicx.Listener` closes connections with an application code that says why. Change them with `:close_codes` to fit your protocol:

| Reason | Default code | Text |
| --- | ---: | --- |
| `normal`: the handler returned | 0 | |
| `crashed`: the handler crashed or was killed | 1 | `internal error`, or none if killed |
| `full`: `max_connections` was reached | 2 | `server full` |
| `shutdown`: the listener is stopping | 3 | `server shutting down` |

## Delivery and recovery

A completed write indicates local acceptance. `finish/1` queues FIN, leaving the receive half usable. Pass `fin: true` to `send/3` or `send_async/3` to write `iodata()` and finish the send half in one operation (a partial failure does not finish the stream). Neither proves receipt.

Closing a connection immediately discards data the peer has not received. Before closing, call `drain/2` to wait until the peer has acknowledged every finished stream, or `wait_delivered/2` for a single one:

```elixir
:ok = Quicx.send(stream, reply, fin: true)
:ok = Quicx.drain(conn)
:ok = Quicx.close(conn)
```

An acknowledgement comes from the peer's QUIC stack, and says nothing about whether its application read or processed the data. Some implementations drop unread data when the connection closes. When it matters, have the peer reply, or let the side that receives last close the connection.

The socket can remain bound briefly during transport draining. Closing a stream stops receiving, and resets the send half unless it was finished. To abandon a finished stream, use `reset/2`. `reset/2` and `stop_sending/2` interrupt just one half. Application codes range from zero through 2^62 − 1. Local close reasons are capped at 1,024 bytes. Use `wait_closed/2` or synchronous `close_reason/1` to observe connection closure and inspect `{:peer_closed, code, reason}` (bounded to 1,024 bytes), `:closed`, `:timeout`, `{:tls, detail}`, or `:transport`.

`send_async/3` returns `{:ok, ref}` on submission. Consume exactly one `{:quicx_reply, ref, result}` in that process. The default write deadline applies unless overridden via `timeout:`. A rejected submission has no later reply. The result is the same as for `send/3`. When a write fails after accepting bytes, `{:error, {:partial, n, reason}}` identifies the accepted prefix. Resume from byte n only if the stream remains writable. Replaying a whole message risks duplication. Reads use cancellation-safe ordered chunks. `recv/3` returns `:eof` after buffered bytes drain.

Priorities are local signed 32-bit integers. Higher values take precedence among eligible sends. They cannot bypass flow control or preempt packets already queued, and sustained high priority traffic can starve other streams.

Datagrams preserve message boundaries but can be lost, reordered or duplicated. Check `max_datagram_size/1` for the path and peer limit. Outbound saturation rejects the new message with `:queue_full`, including when the configured buffer is too small. Incoming buffer pressure can discard older messages. Use `:disabled` for local disablement, `:unsupported` for a peer without receive support and `:too_large` for excessive payloads. Treat the size as a snapshot.

## QLOG

To see why a connection is slow or losing packets, pass a directory as `:qlog` when listening or connecting:

```elixir
{:ok, conn} = Quicx.connect("example.com", 4433, alpn: ["my-app/1"], qlog: "/var/tmp/quicx-qlog")
```

Quicx creates the directory if needed and writes one file per connection attempt, named `<unix ms>-<client or server>-<os pid>-<number>.sqlog`. Files use the QLOG draft 0.3 JSON-SEQ format. The title inside each file names the role and the peer's address. A directory that cannot be created or written to returns `{:error, :qlog}`.

Files record packets sent, received and lost, plus round-trip time, congestion window and bytes in flight. They contain peer addresses and connection IDs, but no keys or application data, and are readable only by their owner.

QLOG is meant for diagnosis rather than permanent use. Recording every packet is expensive: in a local bulk transfer with both sides logging, throughput fell by more than half. The cost remains for the life of a logged connection, even once its file is full.

* A file stops at `qlog_max_bytes`, always after a complete record.
* No new files start while the directory holds `qlog_max_files` logs, so unwanted traffic cannot fill the disk. Quicx never deletes logs. Remove old ones to resume, which takes effect within about a second.
* File writes happen on a separate thread, so a slow disk never holds up traffic. If the disk cannot keep up, some records are skipped.
* Neither limit affects the connection itself.

## Diagnostics

* `{:tls, detail}` covers certificate files, trust, name and handshake negotiation failures. See `t:Quicx.Error.tls_detail/0` for every detail. The most common are:
  * `:cert_unreadable`, `:key_unreadable` and `:ca_unreadable`: the file is missing or its permissions are wrong. The `_invalid` variants mean it holds no usable PEM data, and `:key_mismatch` that the key belongs to another certificate. Elliptic-curve keys made by the `openssl` that ships with macOS also give `:key_mismatch`, unless created with `-pkeyopt ec_param_enc:named_curve`.
  * `:unknown_ca`: the certificate's issuer is not trusted, or a pinned hash does not match.
  * `:bad_certificate`: often a hostname that is not among the certificate's SANs. Check `:server_name`.
  * `:no_application_protocol`: the two sides have no ALPN name in common.
* A server that refuses a connection, for example because its backlog is full, produces `:transport`. `:dns` and `:bind` identify address resolution and socket errors. `:address_family` means a client from `open_client/1` is bound to IPv4 and the host only has IPv6 addresses, or the other way round. Bind to `"::"` to reach both.
* `:qlog` means the QLOG directory could not be created or written to.
* `:busy` means the handle is already in use: another read or write is in progress on the same stream, or active delivery is armed. It never depends on other connections.
* `:invalid_handle` means the first argument is not a handle of the right kind. `:invalid_options` covers all other arguments.
* `:wrong_direction` indicates a missing stream half. `:closed`, `:timeout` and `:transport` denote local shutdown, a deadline or transport failure. Peer errors preserve codes as `{:peer_closed, code}`, `{:reset, code}` and `{:stopped, code}`.
* `stats/1` on a connection reports path RTT and minimum RTT in microseconds, congestion window and loss in bytes, current path MTU, congestion events, sent and lost packets, UDP bytes including overhead, and sent and received DATAGRAM frame counts. The local queue-full counter records rejected sends. These counters do not measure application delivery. `pending_operations` counts calls in progress across the whole VM.
* See `Quicx.Telemetry` for the operation and listener events. Async sends and unsolicited events do not emit this event.
* For a checksum failure, check the installed version, target and staging origin. Remove only the affected cached file and retry from a trusted source. Set `RUSTLER_PRECOMPILED_GLOBAL_CACHE_PATH` to an existing populated cache for offline builds. Unsupported targets require an explicit source build and the Rustler dependency.
* Stop listeners before upgrading. Runtime shutdown cancels outstanding requests and closes sockets. Existing handles cannot be reused after restart. Native hot upgrades and unloading a live NIF are unsupported. Restart the VM when replacing the shared library.
