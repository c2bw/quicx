# Changelog

## Unreleased

* Writes of up to 16 KB, `finish/1` and datagrams now run in the calling process when they can finish at once, instead of being handed to another thread and back. In a local benchmark, that gives about 14% more small requests per second on a single stream, and about 2.5 times as many with 32 connections of 64 streams each. Nothing changes in how they are used.

## 0.1.3 — 2026-12-28

* Listeners, client endpoints and connections now stay open until they are closed or their owner exits, like `:gen_tcp` sockets. Until now, garbage collection closed them once their handle was no longer used. Close connections explicitly in processes that live long. Streams are unchanged.
* Added `export_keying_material/4` to derive key material that both ends of a connection share.
* `Quicx.Listener.stats/1` and the `[:quicx, :listener, :stats]` event now include `connections`, the number of handlers running.
* Fixed a crash of `Quicx.Listener`, which could happen when an acceptor process died while the listener was at `max_connections`.
* Connecting to a name with IPv4 and IPv6 addresses now starts with the one the system prefers. Hosts that only IPv6 can reach no longer take an extra 250 ms.
* Session stores now notice changes to the system's trusted roots within a minute, instead of never.

## 0.1.2 — 2026-12-28

* Added `notify_stop` to `setopts/2`, which sends `{:quicx, stream, {:stopped, code}}` when the peer stops reading a stream. Unlike `wait_delivered/2`, it also reports a peer that stops after everything was delivered.
* Added `max_uni_streams` and `max_bidi_streams` to limit each type of stream separately. Both default to `max_streams`.
* Fixed a `notify_close` message that could still arrive just after turning it off.

## 0.1.1 — 2026-12-28

* Added `padding` to send every packet with application data at one size, which hides the length of short messages. It uses QUIC PADDING frames and is off by default.

## 0.1.0 — 2026-12-27

* Added background handshakes with a bounded backlog, `handshake_timeout`, `max_pending_handshakes` and `retry` address validation. Stalled clients no longer block acceptors, and `accept/2` timeouts no longer abort handshakes.
* Added per-connection QLOG files with `qlog`, `qlog_max_bytes` and `qlog_max_files`.
* Added `drain/2` and `wait_delivered/2` to confirm delivery. Finished streams survive the process that wrote them, and a listener delivers them after its handler returns (`drain_timeout`).
* Added handshake counters: `stats/1` on a listener, `Quicx.Listener.stats/1` and the `[:quicx, :listener, :stats]` event.
* TLS errors are `{:tls, detail}`, for example `{:tls, :unknown_ca}`.
* Turning off active delivery with `setopts/2` never lets a last message arrive afterwards.
* Waiting calls use no shared capacity, so idle or unresponsive peers cannot make other connections return `:busy`. Name lookups have their own threads (`max_dns_lookups`).
* A stopping `Quicx.Listener` refuses new clients and lets handlers finish within `shutdown_timeout`. `stop_accepting/3` does the same for your own listeners.
* `Quicx.Listener` tells peers why it closed a connection (`:close_codes`), `exit_code` does so for connections whose owner exits, and `close/3` works on endpoints.
* `send/3` and `send_async/3` accept data of any size.
* UDP sockets ask for 2 MiB buffers, which avoids packet loss under load (`recbuf`, `sndbuf`).
* Closing a connection with a full congestion window tells the peer at once, instead of leaving it to its idle timeout.
* Added verified QUIC endpoints, reusable client UDP endpoints (`open_client/1` + `connect/4`), live client connection migration (`migrate/2`), Happy Eyeballs IPv4/IPv6 DNS fallback, bidirectional and unidirectional streams, datagrams, peer application codes and `wait_closed/2` / `close_reason/1`.
* Added mTLS (`verify_client`, client certs, `peercert/1`, `peercerts/1`), in-memory PEM certs/keys/CAs, SNI multi-cert selection, zero-downtime live `reload_certs/2`, SHA-256 certificate pinning (`verify_cert_hashes`), explicit `verify: :none` opt-in, and TLS 1.3 session resumption / 0-RTT (`new_session_store/1`, `connect_0rtt/3,4`, `accept_0rtt/2`, `wait_handshake/2`, `:zero_rtt_rejected`).
* Added monitored handles with `Inspect` formatting, passive and credit-based reads (`active:` for stream chunks and datagrams, `active_streams:` for incoming streams, `notify_close:` for connection close events), `iodata()` sends with optional combined `fin: true`, asynchronous writes, coalesced stream reads, explicit partial-write results, synchronous fast-path metadata queries and tracked shutdown reply draining.
* Added transport tuning options (`max_idle_timeout`, `keep_alive_interval`, `:cubic` / `:bbr` / `:new_reno` congestion control, and NSS `keylog` support), a supervised listener with live cert reload, `early_data`, configurable `shutdown_timeout` and shedding telemetry (`[:quicx, :listener, :rejected]`), operation telemetry, expanded connection statistics, independent `aioquic` and MoQ Lite interoperability tests, concurrent stress benchmarks and staged native packaging across Linux x86_64/ARM64 (GNU + musl) and Apple Silicon.
