defmodule Quicx.Options do
  @moduledoc false
  alias Quicx.SessionStore

  @common [
    alpn: [],
    datagrams: true,
    datagram_buffer: 262_144,
    recbuf: 2_097_152,
    sndbuf: 2_097_152,
    exit_code: 0,
    chunk_size: 65536,
    max_streams: 128,
    max_uni_streams: nil,
    max_bidi_streams: nil,
    stream_window: 1_250_000,
    connection_window: 4_194_304,
    max_idle_timeout: 30_000,
    keep_alive_interval: nil,
    congestion_control: :cubic,
    padding: nil,
    keylog: nil,
    qlog: nil,
    qlog_max_bytes: 10_485_760,
    qlog_max_files: 100,
    timeout: 5000
  ]

  @base_config %{
    host: "",
    port: 0,
    server_name: "",
    ip: "0.0.0.0",
    certfile: nil,
    keyfile: nil,
    cacertfile: nil,
    cert: nil,
    key: nil,
    cacerts: nil,
    sni_certs: [],
    verify: :peer,
    verify_client: :none,
    verify_cert_hashes: [],
    alpn: [],
    datagrams: true,
    datagram_buffer: 262_144,
    recbuf: 2_097_152,
    sndbuf: 2_097_152,
    exit_code: 0,
    chunk_size: 65536,
    max_uni_streams: 128,
    max_bidi_streams: 128,
    stream_window: 1_250_000,
    connection_window: 4_194_304,
    max_idle_timeout: 30_000,
    keep_alive_interval: nil,
    congestion_control: :cubic,
    padding: nil,
    keylog_env: false,
    keylog_path: nil,
    qlog: nil,
    qlog_max_bytes: 10_485_760,
    qlog_max_files: 100,
    early_data: false,
    session_store: nil,
    handshake_timeout: 10_000,
    max_pending_handshakes: 1024,
    retry: :auto
  }

  def validate(role, host, port, opts) do
    host = address(host)

    defaults =
      if role == :listen do
        [
          ip: "0.0.0.0",
          certfile: nil,
          keyfile: nil,
          cert: nil,
          key: nil,
          sni_certs: [],
          verify_client: :none,
          cacertfile: nil,
          cacerts: nil,
          early_data: false,
          handshake_timeout: 10_000,
          max_pending_handshakes: 1024,
          retry: :auto
        ]
      else
        [
          server_name: host,
          cacertfile: nil,
          cacerts: nil,
          certfile: nil,
          keyfile: nil,
          cert: nil,
          key: nil,
          verify: :peer,
          verify_cert_hashes: [],
          early_data: false,
          session_store: nil
        ]
      end

    with true <- is_integer(port) and port in 0..65535 and (role == :listen or port > 0),
         true <- unique_keyword?(opts),
         {:ok, opts} <- Keyword.validate(opts, defaults ++ @common),
         m = opts |> Map.new(&normalize/1) |> stream_limits(),
         true <- valid?(m),
         {:ok, sni_certs} <- validate_sni(Map.get(m, :sni_certs, [])),
         true <- valid_role?(role, host, m) do
      {keylog_env, keylog_path} =
        case m.keylog do
          nil -> {false, nil}
          true -> {true, nil}
          path -> {false, path}
        end

      store_resource =
        case Map.get(m, :session_store) do
          %SessionStore{resource: resource} -> resource
          nil -> nil
        end

      cfg =
        @base_config
        |> Map.merge(Map.delete(m, :keylog))
        |> Map.merge(%{
          host: host,
          port: port,
          sni_certs: sni_certs,
          session_store: store_resource,
          max_idle_timeout:
            if(m.max_idle_timeout == :infinity, do: nil, else: m.max_idle_timeout),
          keylog_env: keylog_env,
          keylog_path: keylog_path
        })

      {:ok, cfg, m.timeout}
    else
      _ -> {:error, :invalid_options}
    end
  end

  def validate_client_endpoint(opts) do
    with true <- unique_keyword?(opts),
         {:ok, opts} <-
           Keyword.validate(opts,
             ip: "0.0.0.0",
             port: 0,
             recbuf: 2_097_152,
             sndbuf: 2_097_152,
             timeout: 5000
           ),
         m = Map.new(opts, &normalize/1),
         true <-
           timeout?(m.timeout) and is_integer(m.port) and m.port in 0..65535 and
             valid_ip?(m.ip) and valid_buffers?(m) do
      {:ok, Map.merge(@base_config, Map.delete(m, :timeout)), m.timeout}
    else
      _ -> {:error, :invalid_options}
    end
  end

  def validate_migrate(opts) do
    with true <- unique_keyword?(opts),
         {:ok, opts} <- Keyword.validate(opts, ip: nil, port: 0, timeout: 5000),
         m = Map.new(opts, &normalize/1),
         true <-
           timeout?(m.timeout) and is_integer(m.port) and m.port in 0..65535 and
             (is_nil(m.ip) or valid_ip?(m.ip)) do
      {:ok, Map.merge(@base_config, %{ip: m.ip || "", port: m.port}), m.timeout}
    else
      _ -> {:error, :invalid_options}
    end
  end

  def validate_reload_certs(opts) do
    with true <- unique_keyword?(opts),
         {:ok, opts} <-
           Keyword.validate(opts,
             certfile: nil,
             keyfile: nil,
             cert: nil,
             key: nil,
             sni_certs: [],
             timeout: 5000
           ),
         m = Map.new(opts),
         true <- timeout?(m.timeout) and valid_cert_pair?(m, true),
         {:ok, sni_certs} <- validate_sni(m.sni_certs) do
      cfg =
        Map.merge(@base_config, %{
          certfile: m.certfile,
          keyfile: m.keyfile,
          cert: m.cert,
          key: m.key,
          sni_certs: sni_certs
        })

      {:ok, cfg, m.timeout}
    else
      _ -> {:error, :invalid_options}
    end
  end

  def send_opts(t, _default) when t == :infinity or is_integer(t) do
    if timeout?(t), do: {:ok, t, 0}, else: {:error, :invalid_options}
  end

  def send_opts(opts, default) do
    with true <- unique_keyword?(opts),
         {:ok, opts} <- Keyword.validate(opts, timeout: default, fin: false),
         t = opts[:timeout],
         fin = opts[:fin],
         true <- timeout?(t) and is_boolean(fin) do
      {:ok, t, if(fin, do: 1, else: 0)}
    else
      _ -> {:error, :invalid_options}
    end
  end

  def iodata_size(data) when is_binary(data), do: {:ok, byte_size(data)}

  def iodata_size(data) when is_list(data) do
    {:ok, IO.iodata_length(data)}
  rescue
    ArgumentError -> {:error, :invalid_options}
  end

  def iodata_size(_), do: {:error, :invalid_options}

  def timeout?(:infinity), do: true
  def timeout?(t), do: is_integer(t) and t in 0..4_294_967_295

  def code?(code), do: is_integer(code) and code in 0..4_611_686_018_427_387_903

  @doc """
  Native operations for `setopts/2`, or an error if any option is invalid.
  """
  def demand(kind, opts) do
    with true <- opts != [] and unique_keyword?(opts),
         ops = Enum.map(opts, &demand_op(kind, &1)),
         false <- :error in ops do
      {:ok, ops}
    else
      _ -> {:error, :invalid_options}
    end
  end

  defp demand_op(_, {:active, n}), do: credit(:active, n)
  defp demand_op(:connection, {:active_streams, n}), do: credit(:active_streams, n)

  defp demand_op(:connection, {:notify_close, on}) when is_boolean(on),
    do: {:notify_close, if(on, do: 1, else: 0)}

  defp demand_op(:stream, {:notify_stop, on}) when is_boolean(on),
    do: {:notify_stop, if(on, do: 1, else: 0)}

  defp demand_op(_, _), do: :error

  defp credit(op, false), do: {op, 0}
  defp credit(op, :once), do: {op, 1}
  defp credit(op, n) when n in 1..65_535, do: {op, n}
  defp credit(_, _), do: :error

  defp stream_limits(m) do
    for key <- [:max_uni_streams, :max_bidi_streams], is_nil(m[key]), reduce: m do
      m -> %{m | key => m.max_streams}
    end
  end

  defp normalize({:ip, ip}), do: {:ip, address(ip)}
  defp normalize(option), do: option

  # An invalid tuple stays as it is and fails validation.
  defp address(ip) when is_tuple(ip) do
    case :inet.ntoa(ip) do
      {:error, _} -> ip
      text -> List.to_string(text)
    end
  end

  defp address(ip), do: ip

  defp unique_keyword?(opts),
    do: Keyword.keyword?(opts) and length(Keyword.keys(opts) |> Enum.uniq()) == length(opts)

  defp valid?(m) do
    is_boolean(m.datagrams) and is_boolean(m.early_data) and timeout?(m.timeout) and
      timeout?(m.max_idle_timeout) and
      (is_nil(m.keep_alive_interval) or
         (is_integer(m.keep_alive_interval) and m.keep_alive_interval in 100..4_294_967_295)) and
      m.congestion_control in [:cubic, :bbr, :new_reno] and
      (is_nil(m.padding) or (is_integer(m.padding) and m.padding in 1200..1452)) and
      (is_nil(m.keylog) or m.keylog == true or string?(m.keylog, 4096)) and
      (is_nil(m.qlog) or string?(m.qlog, 4096)) and
      is_integer(m.qlog_max_bytes) and m.qlog_max_bytes in 1024..1_099_511_627_776 and
      is_integer(m.qlog_max_files) and m.qlog_max_files in 1..100_000 and
      m.chunk_size in 1..65536 and
      Enum.all?([m.max_streams, m.max_uni_streams, m.max_bidi_streams], &(&1 in 0..65535)) and
      m.stream_window in 1024..67_108_864 and
      m.connection_window in 1024..268_435_456 and m.datagram_buffer in 1..16_777_216 and
      valid_buffers?(m) and code?(m.exit_code) and
      is_list(m.alpn) and length(m.alpn) in 1..32 and
      Enum.all?(m.alpn, &(is_binary(&1) and byte_size(&1) in 1..255))
  end

  defp valid_buffers?(m), do: m.recbuf in 1024..268_435_456 and m.sndbuf in 1024..268_435_456

  defp valid_role?(:listen, _, m) do
    valid_ip?(m.ip) and valid_cert_pair?(m, true) and
      m.verify_client in [:none, :optional, :required] and
      valid_ca?(m, m.verify_client != :none) and
      is_integer(m.handshake_timeout) and m.handshake_timeout in 1..4_294_967_295 and
      is_integer(m.max_pending_handshakes) and m.max_pending_handshakes in 1..65_536 and
      m.retry in [:auto, :always, :never]
  end

  defp valid_role?(:connect, host, m) do
    string?(host, 253) and string?(m.server_name, 253) and
      m.verify in [:peer, :none] and
      valid_cert_hashes?(m.verify_cert_hashes) and
      not (m.verify == :none and m.verify_cert_hashes != []) and
      (is_nil(m.session_store) or match?(%SessionStore{}, m.session_store)) and
      valid_ca?(m, false) and
      valid_cert_pair?(m, false)
  end

  defp valid_cert_hashes?(list) when is_list(list) and length(list) <= 64 do
    Enum.all?(list, &(is_binary(&1) and byte_size(&1) == 32))
  end

  defp valid_cert_hashes?(_), do: false

  defp valid_ca?(m, required) do
    has_file = not is_nil(m.cacertfile)
    has_pem = not is_nil(m.cacerts)

    cond do
      has_file and has_pem -> false
      has_file -> string?(m.cacertfile, 4096)
      has_pem -> pem_binary?(m.cacerts)
      required -> false
      true -> true
    end
  end

  defp valid_cert_pair?(m, required) do
    has_certfile = not is_nil(m.certfile)
    has_cert = not is_nil(m.cert)
    has_keyfile = not is_nil(m.keyfile)
    has_key = not is_nil(m.key)

    cert_ok =
      cond do
        has_certfile and has_cert -> :invalid
        has_certfile -> if(string?(m.certfile, 4096), do: :present, else: :invalid)
        has_cert -> if(pem_binary?(m.cert), do: :present, else: :invalid)
        true -> :absent
      end

    key_ok =
      cond do
        has_keyfile and has_key -> :invalid
        has_keyfile -> if(string?(m.keyfile, 4096), do: :present, else: :invalid)
        has_key -> if(pem_binary?(m.key), do: :present, else: :invalid)
        true -> :absent
      end

    case {cert_ok, key_ok} do
      {:present, :present} -> true
      {:absent, :absent} -> not required
      _ -> false
    end
  end

  defp validate_sni(entries) when is_list(entries) and length(entries) <= 256 do
    Enum.reduce_while(entries, {:ok, [], MapSet.new()}, fn entry, {:ok, acc, seen} ->
      with {host, opts} <- entry,
           true <- string?(host, 253),
           lower = String.downcase(host),
           false <- MapSet.member?(seen, lower),
           true <- unique_keyword?(opts),
           {:ok, opts} <-
             Keyword.validate(opts, certfile: nil, keyfile: nil, cert: nil, key: nil),
           m = Map.new(opts),
           true <- valid_cert_pair?(m, true) do
        item = %{
          host: lower,
          certfile: m.certfile,
          keyfile: m.keyfile,
          cert: m.cert,
          key: m.key
        }

        {:cont, {:ok, [item | acc], MapSet.put(seen, lower)}}
      else
        _ -> {:halt, :error}
      end
    end)
    |> case do
      {:ok, acc, _} -> {:ok, Enum.reverse(acc)}
      :error -> :error
    end
  end

  defp validate_sni(_), do: :error

  defp valid_ip?(ip),
    do: string?(ip, 64) and match?({:ok, _}, :inet.parse_strict_address(String.to_charlist(ip)))

  defp pem_binary?(b), do: is_binary(b) and byte_size(b) in 1..1_048_576

  defp string?(s, n),
    do:
      is_binary(s) and byte_size(s) in 1..n and String.valid?(s) and
        not String.contains?(s, <<0>>)
end
