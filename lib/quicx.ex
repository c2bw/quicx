defmodule Quicx do
  @moduledoc """
  Certificate-verified QUIC transport with passive streams and credit-based delivery.

  Timeouts are in milliseconds or `:infinity`. The default is 5,000 ms.
  Each handle starts under the control of the process that created it.
  See the operations guide for TLS options, backpressure and event ordering.
  """

  @doc group: :diagnostics
  @doc "Returns the loaded native version."
  @spec version() :: String.t()
  defdelegate version(), to: Quicx.Native

  @doc group: :diagnostics
  @doc "Native ABI, transport features, congestion controllers and runtime limits."
  @spec capabilities() :: map()
  defdelegate capabilities(), to: Quicx.Native
  alias Quicx.{Native, Endpoint, Connection, Stream, SessionStore, Options}
  @type handle :: Endpoint.t() | Connection.t() | Stream.t()
  @type reason :: Quicx.Error.reason()
  @type close_info ::
          {:peer_closed, Quicx.Error.code(), binary()}
          | :closed
          | :timeout
          | {:tls, Quicx.Error.tls_detail()}
          | :transport
  @type host :: String.t() | :inet.ip_address()
  @type result(t) :: {:ok, t} | {:error, reason()}
  @type status :: :ok | {:error, reason()}
  @type send_opt :: {:timeout, timeout()} | {:fin, boolean()}
  @default 5000

  defguardp is_handle(h)
            when is_struct(h, Endpoint) or is_struct(h, Connection) or is_struct(h, Stream)

  @doc group: :endpoints
  @doc """
  Binds a UDP listener with PEM certs/keys (via `:certfile`/`:keyfile` or
  in-memory `:cert`/`:key`) and a nonempty `:alpn` list. Port zero selects an
  ephemeral port. Supports optional `:sni_certs`, `:verify_client` (`:none`,
  `:optional`, `:required`), and `:cacertfile`/`:cacerts` for mTLS.

  Handshakes run in the background and are bounded by `:handshake_timeout`
  (default `10_000` ms), `:max_pending_handshakes` (default `1024`) and `:retry`
  (`:auto`, `:always` or `:never`). See the operations guide.
  """
  @spec listen(:inet.port_number(), keyword()) :: result(Endpoint.t())
  def listen(port, opts) do
    with {:ok, cfg, timeout} <- Options.validate(:listen, "", port, opts) do
      create(:listen, timeout, cfg)
    end
  end

  @doc group: :endpoints
  @doc """
  Opens a reusable client UDP endpoint for multiplexing multiple outbound
  connections over one socket via `connect/4`. Accepts `ip:` (default `"0.0.0.0"`),
  `port:` (default `0`), `recbuf:`, `sndbuf:` and `timeout:`. Use `ip: "::"` to reach both IPv4 and IPv6
  hosts.
  """
  @spec open_client(keyword()) :: result(Endpoint.t())
  def open_client(opts \\ []) do
    with {:ok, cfg, timeout} <- Options.validate_client_endpoint(opts) do
      create(:open_client, timeout, cfg)
    end
  end

  @doc group: :endpoints
  @doc """
  Connects using an ephemeral client UDP endpoint. Verifies peer certificates
  and hostname by default using system roots or `:cacertfile`/`:cacerts`.
  Supports `:verify_cert_hashes` for SHA-256 leaf pinning, `:verify` (`:peer`
  or `:none`), and client `:certfile`/`:cert` + `:keyfile`/`:key` for mTLS.

  `host` is a name, a numeric address or an address tuple such as `{127, 0, 0, 1}`.
  """
  @spec connect(host(), :inet.port_number(), keyword()) :: result(Connection.t())
  def connect(host, port, opts) do
    with {:ok, cfg, timeout} <- Options.validate(:connect, host, port, opts) do
      create(:connect, timeout, cfg)
    end
  end

  @doc group: :tls
  @doc """
  Creates a bounded in-memory TLS 1.3 session ticket store (`1..65_536` entries)
  for session resumption and 0-RTT via `:session_store`.
  """
  @spec new_session_store(pos_integer()) :: result(SessionStore.t())
  def new_session_store(max_entries \\ 256)

  def new_session_store(max_entries) when is_integer(max_entries) and max_entries in 1..65_536 do
    Native.new_session_store(max_entries)
  end

  def new_session_store(_), do: {:error, :invalid_options}

  @doc group: :endpoints
  @doc """
  Connects using an existing client `Quicx.Endpoint` created by `open_client/1`,
  multiplexing multiple connections onto the same local UDP socket.
  """
  @spec connect(Endpoint.t(), host(), :inet.port_number(), keyword()) ::
          result(Connection.t())
  def connect(%Endpoint{} = client, host, port, opts) do
    with {:ok, cfg, timeout} <- Options.validate(:connect, host, port, opts) do
      call(:connect, client, timeout, 0, "", cfg)
    end
  end

  def connect(_, _, _, _), do: {:error, :invalid_handle}

  @doc group: :tls
  @doc """
  Connects with 0-RTT early data when `:session_store` holds a valid TLS 1.3
  ticket for the target server. Returns `{:ok, conn, true}` when 0-RTT was
  entered immediately, or `{:ok, conn, false}` when it fell back to a full
  1-RTT handshake. Call `wait_handshake/2` to confirm server acceptance of 0-RTT.
  Only send idempotent requests in 0-RTT data (vulnerable to replay).
  """
  @spec connect_0rtt(host(), :inet.port_number(), keyword()) ::
          {:ok, Connection.t(), boolean()} | {:error, reason()}
  def connect_0rtt(host, port, opts) when is_list(opts) do
    with {:ok, cfg, timeout} <-
           Options.validate(:connect, host, port, Keyword.put_new(opts, :early_data, true)) do
      create(:connect_early, timeout, %{cfg | early_data: true})
    end
  end

  def connect_0rtt(_, _, _), do: {:error, :invalid_options}

  @doc group: :tls
  @doc "Like `connect_0rtt/3`, reusing a client `Quicx.Endpoint` created by `open_client/1`."
  @spec connect_0rtt(Endpoint.t(), host(), :inet.port_number(), keyword()) ::
          {:ok, Connection.t(), boolean()} | {:error, reason()}
  def connect_0rtt(%Endpoint{} = client, host, port, opts) when is_list(opts) do
    with {:ok, cfg, timeout} <-
           Options.validate(:connect, host, port, Keyword.put_new(opts, :early_data, true)) do
      call(:connect_early, client, timeout, 0, "", %{cfg | early_data: true})
    end
  end

  def connect_0rtt(%Endpoint{}, _, _, _), do: {:error, :invalid_options}
  def connect_0rtt(_, _, _, _), do: {:error, :invalid_handle}

  @doc group: :tls
  @doc """
  Atomically replaces the default certificate/key and optional `:sni_certs` on a
  running listener endpoint without dropping existing connections.
  """
  @spec reload_certs(Endpoint.t(), keyword()) :: status()
  def reload_certs(%Endpoint{} = e, opts) do
    with {:ok, cfg, timeout} <- Options.validate_reload_certs(opts) do
      call(:reload_certs, e, timeout, 0, "", cfg)
    end
  end

  def reload_certs(_, _), do: {:error, :invalid_handle}

  @doc group: :tls
  @doc """
  Migrates a client `Quicx.Endpoint` (from `open_client/1`) or a standalone
  client `Quicx.Connection` (from `connect/3`) to a fresh local UDP socket
  without dropping active connections. Accepts optional `ip:` (defaults to the
  current bind IP), `port:` (default `0`), and `timeout:`. Returns the new local
  `{ip, port}`, or `{:error, :address_family}` when moving between IPv4 and IPv6.
  """
  @spec migrate(Endpoint.t() | Connection.t(), keyword()) ::
          result({:inet.ip_address(), :inet.port_number()})
  def migrate(handle, opts \\ [])

  def migrate(handle, opts) when is_struct(handle, Endpoint) or is_struct(handle, Connection) do
    with {:ok, cfg, timeout} <- Options.validate_migrate(opts),
         {:ok, {ip, port}} <- call(:migrate, handle, timeout, 0, "", cfg),
         {:ok, addr} <- :inet.parse_address(String.to_charlist(ip)) do
      {:ok, {addr, port}}
    end
  end

  def migrate(_, _), do: {:error, :invalid_handle}

  @doc group: :endpoints
  @doc """
  Takes the next connection with a completed handshake. The caller owns it.

  A timeout ends the wait without aborting handshakes in progress. A failed
  handshake is returned as an error such as
  `{:error, {:tls, :no_application_protocol}}`, and later calls can still succeed.
  `{:error, :closed}` means the listener is gone.
  """
  @spec accept(Endpoint.t(), timeout()) :: result(Connection.t())
  def accept(e, t \\ @default), do: call(:accept, e, t)

  @doc group: :lifecycle
  @doc """
  Starts a graceful shutdown of a listener.

  New clients are refused, connections nobody has accepted yet close with `code`
  and `reason`, and `accept/2` returns `{:error, :closed}`. On accepted
  connections, `accept_stream/2` returns the streams that have already arrived,
  then `{:error, :closed}`. Everything else keeps working, so handlers can finish
  what they started. Call `close/3` on the listener once they have.

  `Quicx.Listener` does all this when it stops.
  """
  @spec stop_accepting(Endpoint.t(), non_neg_integer(), binary()) :: status()
  def stop_accepting(e, code \\ 0, reason \\ "")

  def stop_accepting(%Endpoint{} = e, code, reason)
      when code in 0..4_611_686_018_427_387_903 and is_binary(reason) and
             byte_size(reason) <= 1024,
      do: call(:stop_accepting, e, @default, code, reason)

  def stop_accepting(e, _, _), do: invalid(e, Endpoint)

  @doc group: :tls
  @doc """
  Accepts an incoming connection as soon as 0-RTT early data can be read (when
  the listener was started with `early_data: true`). Call `wait_handshake/2` to
  wait for full 1-RTT handshake completion before non-idempotent operations.

  If the listener verifies client certificates, this waits for the handshake, so
  a connection is never handed out before its client has been checked.
  """
  @spec accept_0rtt(Endpoint.t(), timeout()) :: result(Connection.t())
  def accept_0rtt(e, t \\ @default), do: call(:accept_early, e, t)

  @doc group: :tls
  @doc """
  Waits for full TLS 1.3 handshake completion on a connection opened with
  `connect_0rtt/3,4` or `accept_0rtt/2`. Returns `{:ok, true}` if 0-RTT was
  accepted by the server, or `{:ok, false}` if 0-RTT was rejected / 1-RTT was
  used.
  """
  @spec wait_handshake(Connection.t(), timeout()) :: result(boolean())
  def wait_handshake(c, t \\ @default), do: call(:wait_handshake, c, t)

  @doc group: :tls
  @doc """
  Derives `length` bytes of key material from the TLS session (RFC 8446,
  section 7.5). Both ends get the same bytes for the same `label`, `context` and
  `length`, and nobody else can compute them, which lets a protocol tie a login or
  a token to this connection.

  `label` takes 1 to 249 bytes, `context` up to 65,535 and `length` is at most
  8,160. On a 0-RTT connection this waits for the handshake, for up to `timeout`.
  """
  @spec export_keying_material(Connection.t(), binary(), binary(), pos_integer(), timeout()) ::
          result(binary())
  def export_keying_material(c, label, context, length, timeout \\ @default)

  def export_keying_material(%Connection{} = c, label, context, length, timeout)
      when is_binary(label) and byte_size(label) in 1..249 and is_binary(context) and
             byte_size(context) <= 65_535 and length in 1..8_160,
      do:
        call(
          :export_key,
          c,
          timeout,
          length,
          <<byte_size(label), label::binary, context::binary>>
        )

  def export_keying_material(c, _, _, _, _), do: invalid(c, Connection)

  @doc group: :streams
  @doc """
  Opens a uni or bidi stream. Write or finish before waiting for remote acceptance.

  End every stream with `fin: true`, `finish/1` or `reset/2`. An unfinished stream
  is reset once its handle is no longer used or its owner exits, which discards
  undelivered data. A finished stream is delivered even then, as long as the
  connection stays open.
  """
  @spec open_stream(Connection.t(), :uni | :bidi, timeout()) :: result(Stream.t())
  def open_stream(c, dir, t \\ @default)
  def open_stream(c, :uni, t), do: call(:open_uni, c, t)
  def open_stream(c, :bidi, t), do: call(:open_bidi, c, t)
  def open_stream(c, _, _), do: invalid(c, Connection)

  @doc group: :streams
  @doc "Accepts either stream direction. The caller owns the returned stream."
  @spec accept_stream(Connection.t(), timeout()) :: result(Stream.t())
  def accept_stream(c, t \\ @default), do: call(:accept_stream, c, t)

  @doc group: :streams
  @doc """
  Writes `iodata` of any size, and returns once all of it has been accepted for
  sending. Allow a longer timeout for large data or slow links. The third argument accepts a timeout or options
  `[timeout: timeout(), fin: boolean()]`. Setting `fin: true` finishes the send
  half in the same operation after all bytes are accepted. On partial failure
  returns `{:error, {:partial, accepted_bytes, reason}}` without finishing.
  """
  @spec send(Stream.t(), iodata(), timeout() | [send_opt()]) :: status()
  def send(s, data, timeout_or_opts \\ @default)

  def send(%Stream{} = s, data, timeout_or_opts) do
    with {:ok, _} <- Options.iodata_size(data),
         {:ok, t, fin} <- Options.send_opts(timeout_or_opts, @default) do
      call(:write, s, t, fin, IO.iodata_to_binary(data))
    end
  end

  def send(s, _, _), do: invalid(s, Stream)

  @doc group: :streams
  @doc """
  Submits one asynchronous write of `iodata`. Accepts optional
  `[timeout: timeout(), fin: boolean()]`. Receive `{:quicx_reply, ref, result}`.
  """
  @spec send_async(Stream.t(), iodata(), [send_opt()]) :: result(reference())
  def send_async(s, data, opts \\ [])

  def send_async(%Stream{} = s, data, opts) when is_list(opts) do
    with {:ok, _} <- Options.iodata_size(data),
         {:ok, t, fin} <- Options.send_opts(opts, @default) do
      submit_async(s, t, fin, IO.iodata_to_binary(data))
    end
  end

  def send_async(s, _, _), do: invalid(s, Stream)

  @doc group: :streams
  @doc "Reads a nonempty chunk as owner. Zero means the configured cap. Returns :eof after FIN."
  @spec recv(Stream.t(), non_neg_integer(), timeout()) :: result(binary()) | :eof
  def recv(s, n, t \\ @default)
  def recv(s, n, t) when n in 0..9_223_372_036_854_775_807, do: call(:recv, s, t, n)
  def recv(s, _, _), do: invalid(s, Stream)

  @doc group: :streams
  @doc "Finishes the send half without waiting for acknowledgement."
  @spec finish(Stream.t()) :: status()
  def finish(s), do: call(:finish, s)

  @doc group: :streams
  @doc """
  Waits until the peer has acknowledged everything on a finished stream.

  This confirms that the peer's QUIC stack received the data, not that its
  application read it. Use a reply in your own protocol to confirm that. Returns
  `{:error, {:stopped, code}}` if the peer stopped reading, and does not return
  `:ok` before the stream has been finished. To hear about a peer that stops
  after that, use `notify_stop` in `setopts/2`.
  """
  @spec wait_delivered(Stream.t(), timeout()) :: status()
  def wait_delivered(s, t \\ @default), do: call(:wait_delivered, s, t)

  @doc group: :streams
  @doc "Aborts the send half with an application code."
  @spec reset(Stream.t(), non_neg_integer()) :: status()
  def reset(s, code) when code in 0..4_611_686_018_427_387_903,
    do: call(:reset, s, @default, code)

  def reset(s, _), do: invalid(s, Stream)

  @doc group: :streams
  @doc "Stops the receive half with an application code."
  @spec stop_sending(Stream.t(), non_neg_integer()) :: status()
  def stop_sending(s, code) when code in 0..4_611_686_018_427_387_903,
    do: call(:stop_sending, s, @default, code)

  def stop_sending(s, _), do: invalid(s, Stream)

  @doc group: :streams
  @doc "Higher signed 32-bit priorities are scheduled first among eligible local streams."
  @spec set_priority(Stream.t(), integer()) :: status()
  def set_priority(s, p) when p in -2_147_483_648..2_147_483_647,
    do: call(:priority, s, @default, p)

  def set_priority(s, _), do: invalid(s, Stream)

  @doc group: :lifecycle
  @doc """
  Sets receive demand or connection event notifications. Only the handle owner
  may change these options.

  * `active: false | :once | 1..65_535` — credit-based `{:data, bytes}` (stream)
    or `{:datagram, bytes}` (connection) delivery followed by `:passive`.
  * `active_streams: false | :once | 1..65_535` (connection only) — credit-based
    incoming stream delivery `{:quicx, conn, {:stream, stream}}` (owned by the
    connection owner) followed by `:streams_passive`.
  * `notify_close: true | false` (connection only) — single-shot close
    notification `{:quicx, conn, {:closed, close_info}}`.
  * `notify_stop: true | false` (stream only) — single-shot notification
    `{:quicx, stream, {:stopped, code}}` when the peer calls `stop_sending/2`,
    even after everything was delivered. Turn it on before you finish the stream.

  An invalid list changes nothing. Valid options are applied in the order given,
  stopping at the first error, such as `:busy` for demand that is already armed.
  """
  @spec setopts(Stream.t() | Connection.t(), keyword()) :: status()
  def setopts(%Connection{} = c, opts), do: demand(c, :connection, opts)
  def setopts(%Stream{} = s, opts), do: demand(s, :stream, opts)
  def setopts(_, _), do: {:error, :invalid_handle}

  defp demand(h, kind, opts) do
    with {:ok, ops} <- Options.demand(kind, opts) do
      Enum.reduce_while(ops, :ok, fn {op, arg}, :ok ->
        case call(op, h, @default, arg) do
          :ok -> {:cont, :ok}
          error -> {:halt, error}
        end
      end)
    end
  end

  @doc group: :datagrams
  @doc "Queues one unreliable `iodata` message. A full outbound queue returns :queue_full."
  @spec send_datagram(Connection.t(), iodata()) :: status()
  def send_datagram(%Connection{} = c, data) do
    with {:ok, size} <- Options.iodata_size(data) do
      if size <= 65535,
        do: call(:send_datagram, c, @default, 0, IO.iodata_to_binary(data)),
        else: {:error, :too_large}
    end
  end

  def send_datagram(_, _), do: {:error, :invalid_handle}

  @doc group: :datagrams
  @doc "Reads one complete datagram as the connection owner."
  @spec recv_datagram(Connection.t(), timeout()) :: result(binary())
  def recv_datagram(c, t \\ @default), do: call(:recv_datagram, c, t)

  @doc group: :datagrams
  @doc "Maximum outgoing payload in bytes for the current network path."
  @spec max_datagram_size(Connection.t()) :: result(non_neg_integer())
  def max_datagram_size(c), do: query(:max_datagram_size, c)

  @doc group: :diagnostics
  @doc """
  Returns metrics for a connection or listener.

  Connections report path metrics, plus the number of calls in progress VM-wide.
  Listeners report handshakes since they started: `:completed`, `:failed`,
  `:timed_out`, `:refused` (backlog full) and `:retried` (asked to validate their
  address), plus `:pending`, the part of the backlog currently in use.
  """
  @spec stats(Connection.t() | Endpoint.t()) :: result(map())
  def stats(h), do: query(:stats, h)

  @doc group: :diagnostics
  @doc "Returns the local UDP bind address and port."
  @spec sockname(handle()) :: result({:inet.ip_address(), :inet.port_number()})
  def sockname(h), do: address(:sockname, h)

  @doc group: :diagnostics
  @doc "Returns the remote UDP address and port."
  @spec peername(Connection.t()) :: result({:inet.ip_address(), :inet.port_number()})
  def peername(c), do: address(:peername, c)

  defp address(op, h) do
    with {:ok, {ip, port}} <- query(op, h),
         {:ok, addr} <- :inet.parse_address(String.to_charlist(ip)),
         do: {:ok, {addr, port}}
  end

  @doc group: :diagnostics
  @doc "Returns the ALPN protocol selected in the TLS handshake."
  @spec negotiated_protocol(Connection.t()) :: result(binary())
  def negotiated_protocol(c), do: query(:negotiated_protocol, c)

  @doc group: :tls
  @doc "Returns the peer's leaf DER certificate, or `nil` when no certificate was presented."
  @spec peercert(Connection.t()) :: result(binary() | nil)
  def peercert(c), do: query(:peercert, c)

  @doc group: :tls
  @doc "Returns the peer's presented DER certificate chain (empty list if none)."
  @spec peercerts(Connection.t()) :: result([binary()])
  def peercerts(c), do: query(:peercerts, c)

  @doc group: :lifecycle
  @doc """
  Returns `nil` while the connection is open, or its close reason once closed
  (`{:peer_closed, code, reason}`, `:closed`, `:timeout`, `{:tls, detail}` or
  `:transport`).
  Peer close reason text is bounded to 1,024 bytes.
  """
  @spec close_reason(Connection.t()) :: result(close_info() | nil)
  def close_reason(c), do: query(:close_reason, c)

  @doc group: :lifecycle
  @doc """
  Waits until the connection closes and returns `{:ok, close_info}`, including
  the peer's application code and bounded reason binary when closed by the peer.
  """
  @spec wait_closed(Connection.t(), timeout()) :: result(close_info())
  def wait_closed(c, t \\ @default), do: call(:wait_closed, c, t)

  @doc group: :lifecycle
  @doc "Transfers control to a live local PID. Only the current owner may transfer."
  @spec controlling_process(handle(), pid()) :: status()
  def controlling_process(h, pid) when is_pid(pid) and node(pid) == node(),
    do: call(:transfer, h, @default, 0, "", nil, pid)

  def controlling_process(h, _) when is_handle(h), do: {:error, :invalid_owner}
  def controlling_process(_, _), do: {:error, :invalid_handle}

  @doc group: :lifecycle
  @doc """
  Waits until every finished stream on the connection has been acknowledged or
  stopped by the peer. Call it before `close/1`, which discards undelivered data:

      :ok = Quicx.send(stream, reply, fin: true)
      :ok = Quicx.drain(conn)
      :ok = Quicx.close(conn)

  Unfinished streams are not waited for. See `wait_delivered/2` for one stream,
  and for what an acknowledgement means.
  """
  @spec drain(Connection.t(), timeout()) :: status()
  def drain(c, t \\ @default), do: call(:drain, c, t)

  @doc group: :lifecycle
  @doc """
  Closes the handle immediately. Repeated closes are safe.

  Closing a connection or endpoint discards data the peer has not received. See
  `drain/2`. Closing a stream resets its send half, unless that was finished, in
  which case it is still delivered.
  """
  @spec close(handle()) :: status()
  def close(h), do: call(:close, h)

  @doc group: :lifecycle
  @doc """
  Closes with a QUIC application code and up to 1024 bytes of reason.

  On an endpoint, all its connections close this way.
  """
  @spec close(Connection.t() | Endpoint.t(), non_neg_integer(), binary()) :: status()
  def close(%Stream{}, _, _), do: {:error, :invalid_handle}

  def close(h, code, reason)
      when code in 0..4_611_686_018_427_387_903 and is_binary(reason) and
             byte_size(reason) <= 1024,
      do: call(:close, h, @default, code, reason)

  def close(h, _, _) when is_handle(h), do: {:error, :invalid_options}
  def close(_, _, _), do: {:error, :invalid_handle}

  defp invalid(h, type) when is_struct(h, type), do: {:error, :invalid_options}
  defp invalid(_, _), do: {:error, :invalid_handle}

  defp query(op, h) when is_handle(h) do
    Quicx.Telemetry.measure(op, 0, fn -> Native.query(op, h.resource) end)
  end

  defp query(_, _), do: {:error, :invalid_handle}

  defp create(op, t, cfg), do: request(op, nil, t, 0, "", cfg, self())

  defp call(op, h, t \\ @default, arg \\ 0, data \\ "", cfg \\ nil, target \\ self())

  defp call(op, h, t, arg, data, cfg, target) when is_handle(h),
    do: request(op, h.resource, t, arg, data, cfg, target)

  defp call(_, _, _, _, _, _, _), do: {:error, :invalid_handle}

  defp request(op, resource, t, arg, data, cfg, target) do
    Quicx.Telemetry.measure(op, byte_size(data), fn ->
      if Options.timeout?(t) do
        # Created and matched in one function, so that the VM can skip messages
        # that are already in the mailbox.
        ref = make_ref()

        case Native.submit(ref, op, resource, cfg, arg, data, native_timeout(t), target) do
          :ok ->
            receive do
              {:quicx_reply, ^ref, result} -> result
            end

          # Small writes are usually done by now.
          {:quicx_reply, result} ->
            result

          reason ->
            {:error, reason}
        end
      else
        {:error, :invalid_options}
      end
    end)
  end

  defp submit_async(s, t, fin, data) do
    ref = make_ref()

    case Native.submit(ref, :write, s.resource, nil, fin, data, native_timeout(t), self()) do
      :ok ->
        {:ok, ref}

      {:quicx_reply, result} ->
        Kernel.send(self(), {:quicx_reply, ref, result})
        {:ok, ref}

      reason ->
        {:error, reason}
    end
  end

  defp native_timeout(:infinity), do: nil
  defp native_timeout(t), do: t
end
