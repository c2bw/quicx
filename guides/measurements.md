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

That run predates small writes in the calling process, which come after version 0.1.3. On 28 December 2026, three alternating runs of each version gave these medians:

| Version | Echoes per second |
| --- | ---: |
| 0.1.3 | 25,122 |
| With small writes in the calling process | 62,910 |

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

`bench/soak.exs` mixes long-lived connections with short ones, large and reset streams, datagrams, crashing handlers, killed clients, rejected certificates, 0-RTT, migrations, blocked writers, stopped streams, stream limits and listener restarts. Half of the traffic uses `padding`. It fails if memory, sockets, threads, processes or pending calls keep growing, if anything remains after traffic stops, if an operation gets stuck, or if a long-lived connection breaks.

Run the **Soak test** workflow by hand for five hours on x86_64 Linux, ARM64 Linux and macOS, or run it locally for any number of seconds:

```sh
MIX_ENV=prod QUICX_BUILD=true mix run bench/soak.exs 3600 tmp/soak.csv
```

Five-hour runs on GitHub's hosted runners on 28 December 2026 passed on all three platforms. They used the code of version 0.1.3, so they don't cover small writes in the calling process, which came later. The clients and the server shared one VM.

| Platform | Operations | Failures | Memory, mean of first and last half hour | Highest |
| --- | ---: | ---: | ---: | ---: |
| Linux x86_64 | 8,592,853 | 0 | 246 → 245 MB | 287 MB |
| Linux ARM64 | 8,897,041 | 0 | 223 → 230 MB | 280 MB |
| macOS ARM64 | 6,799,538 | 0 | 177 → 220 MB | 234 MB |

Sockets, threads, processes and pending calls stayed level. The memory allocated by the BEAM also stayed level, so the growth on macOS was in native memory. It slowed from 4–8 MB per half hour in the first half of the run to 1–2 MB at the end, but had not fully stopped. A run just before version 0.1.2 on the same day also passed, with growth of 39–47 MB on all three platforms.

Some growth is expected. Quinn reuses the receive buffers of finished streams and keeps their size until the connection closes, so long-lived connections that receive large streams hold more over time. The amount levels off, because `max_streams` limits how many buffers there are. In a heavy test on x86_64 Linux, where half of the streams carried 1 MB, each connection kept about 3 MB with the default of 128 streams and 0.4 MB with a limit of 8.

On x86_64 and ARM64 Linux, native memory in use stayed level for every kind of short-lived connection in the soak test.

No 24-hour soak has been completed, and wide-area network performance remains unverified.
