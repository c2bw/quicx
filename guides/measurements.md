# Loopback measurements

Local development runs on Linux x86_64, Intel Xeon Gold 5118 at 2.30 GHz, 24 BEAM schedulers, Elixir 1.20.2, OTP 29.0.4, Rust 1.97.1 release mode, four Tokio workers. The host was shared. These are sample observations and should be rerun on deployment hardware.

## Connection and stream load

```sh
MIX_ENV=prod QUICX_BUILD=true mix run bench/loopback.exs 1000 10 1000
```

Setup took 4.965 s for 1,000 verified connections with ten open bidirectional streams each. Each stream transferred a byte. Both peers ran in one VM. After setup the process reported 300,976 KiB RSS and the BEAM reported 86,299,048 allocated bytes. The other streams stayed open during measurement on one stream. Each sample sent the payload, drained exactly its length, consumed the async completion, and received a one-byte application acknowledgement.

| Payload | Samples | Median | p99 | Payload MiB/s |
| --- | ---: | ---: | ---: | ---: |
| 64 bytes | 1,000 | 135 µs | 208 µs | 0.44 |
| 1 MiB | 10 | 4.49 ms | 12.52 ms | 190.20 |

The ten-sample p99 is the maximum. A BEAM process using a 1 ms receive timeout observed a maximum 16.521 ms wake interval across setup and transfers. Peak sampled run queue was two. At the final stats snapshot zero operations were pending. This does not measure peak native queue depth or simultaneous throughput on all streams.

## Concurrent stream stress

```sh
MIX_ENV=prod QUICX_BUILD=true mix run bench/concurrent.exs 32 64 100
```

This workload opens 32 verified connections with 64 bidirectional streams each (2,048 concurrent streams, with separate owner processes per stream) and runs 100 asynchronous 64-byte echoes per stream across all streams simultaneously. All 204,800 verified echoes completed in 9.009 s (22,734 echoes/s) without a rejected call, and with zero missing or duplicate completions.

## Client comparison

```sh
MIX_ENV=prod QUICX_BUILD=true mix compile --force
elixir bench/compare.exs
```

The optional comparison installs quicer 0.4.12 with Mix.install separately. Its MsQuic 2.5.11 source build required CMake, Git submodules and a C/C++ toolchain here. Each client used a verified loopback connection to the same Quicx echo listener, one passive bidirectional stream, 100 warmups and 1,000 sequential 64-byte echoes. The client order was Quicx, quicer, quicer, Quicx.

| Client | Median in µs | p99 in µs |
| --- | --- | --- |
| Quicx | 176, 178 | 378, 256 |
| quicer | 196, 175 | 357, 335 |

The ranges overlap. The test only compares clients for this small echo workload.

## Independent peers and fault cases

The separate interop suite exercises Quicx against two independent peers:

* `aioquic` 1.10.0 in both client and server roles, using TLS hostname and CA verification, ALPN `echo/1`, bidirectional stream echo with FIN, and datagrams.
* An independent Rust MoQ Lite (`moq-lite` 0.12.0 / `web-transport-quinn` 0.11.0) publisher over raw QUIC ALPN `moql`, where Quicx negotiates a MoQ Lite draft-02 session, subscribes to a broadcast track, and drains two media frames and FIN on a server-initiated unidirectional group stream.

The default suite also forwards UDP packets through an in-process proxy that drops every 17th packet and adds 3–15 ms per-packet delay and jitter to induce reordering, checking exact delivery, observed packet loss, and observed reordering; blocks a sender against a 1 KiB receive window; and reconnects twenty times.

## Soak test

`bench/soak.exs` mixes long-lived connections with short ones, large and reset streams, datagrams, crashing handlers, killed clients, rejected certificates, 0-RTT, migrations, blocked writers and listener restarts. Half of the traffic uses `padding`. It fails if memory, sockets, threads, processes or pending calls keep growing, if anything remains after traffic stops, if an operation gets stuck, or if a long-lived connection breaks.

Run the **Soak test** workflow by hand for five hours on x86_64 Linux, ARM64 Linux and macOS, or run it locally for any number of seconds:

```sh
MIX_ENV=prod QUICX_BUILD=true mix run bench/soak.exs 3600 tmp/soak.csv
```

No 24-hour soak has been completed. Long-duration resource growth, migration and wide-area network performance remain unverified.
