defmodule Quicx.Listener do
  @moduledoc """
  Supervised QUIC listener.

  Provide `:port`, `:transport` (listen options), and a `:handler` module
  implementing this behaviour. Optional settings:

  * `:name` — GenServer registration name. Also the child ID, so give each
    listener under one supervisor a name or a different port
  * `:acceptors` — processes handing connections to handlers (`1..256`, default
    `4`). Handshakes run concurrently regardless of this number
  * `:max_connections` — concurrent handler cap (`1..100_000`, default `1024`)
  * `:handler_arg` — argument passed as the second parameter to `handle_connection/2`
  * `:early_data` — accept 0-RTT connections via `Quicx.accept_0rtt/2` (default `false`)
  * `:drain_timeout` — how long to wait for finished streams to be delivered after
    a handler returns, in ms or `:infinity` (default `5_000`)
  * `:stats_interval` — ms between `[:quicx, :listener, :stats]` telemetry events,
    or `nil` to turn them off (default `10_000`)
  * `:shutdown_timeout` — how long handlers may take to finish when the listener
    stops, in ms or `:infinity` (default `3_000`)
  * `:close_codes` — application codes that tell peers why their connection closed
    (default `[normal: 0, crashed: 1, full: 2, shutdown: 3]`). Any you leave out
    keep their default

  Each handler owns its connection until the callback exits. When it returns,
  streams it finished are delivered before the connection closes. When it crashes,
  the connection closes at once. When
  `:max_connections` is reached, excess handshakes are closed and
  `[:quicx, :listener, :rejected]` is emitted via `:telemetry`.

  ## Stopping

  When its supervisor stops the listener, it refuses new clients and waits up to
  `:shutdown_timeout` for handlers to return. Meanwhile `Quicx.accept_stream/2`
  returns `{:error, :closed}` in handlers, so one that serves streams in a loop
  finishes its current stream and returns. Handlers still running at the deadline
  are killed. Raise `:shutdown_timeout` if your requests can take longer.

  If the underlying endpoint closes, the listener stops with `:endpoint_closed`
  and its supervisor can start a new one.

  ## Example

      defmodule MyApp.Handler do
        @behaviour Quicx.Listener

        @impl true
        def handle_connection(conn, _arg) do
          with {:ok, stream} <- Quicx.accept_stream(conn),
               {:ok, data} <- Quicx.recv(stream, 0) do
            Quicx.send(stream, data, fin: true)
          end
        end
      end

      children = [
        {Quicx.Listener,
         port: 4433,
         handler: MyApp.Handler,
         transport: [certfile: "cert.pem", keyfile: "key.pem", alpn: ["my-app/1"]]}
      ]
  """
  use GenServer
  alias Quicx.Options

  @shutdown_timeout 3_000
  @stopping "server shutting down"
  @close_codes [normal: 0, crashed: 1, full: 2, shutdown: 3]

  @doc """
  Handles one connection in its own process, which owns the connection. The
  connection closes when this exits, or once finished streams have been delivered
  after it returns. `arg` is `:handler_arg`.
  """
  @callback handle_connection(Quicx.Connection.t(), term()) :: term()
  @doc "Starts a linked listener."
  @spec start_link(keyword()) :: GenServer.on_start()
  def start_link(opts), do: GenServer.start_link(__MODULE__, opts, Keyword.take(opts, [:name]))

  @doc false
  def child_spec(opts) do
    super(opts)
    |> Map.put(:id, opts[:name] || {__MODULE__, opts[:port]})
    |> Map.put(:shutdown, child_shutdown(opts[:shutdown_timeout] || @shutdown_timeout))
  end

  # Leaves time to clean up after the last handler.
  defp child_shutdown(ms) when is_integer(ms) and ms >= 0, do: ms + 5_000
  defp child_shutdown(_), do: :infinity

  @doc "Returns the bound address and port."
  @spec sockname(GenServer.server()) :: Quicx.result({:inet.ip_address(), :inet.port_number()})
  def sockname(listener), do: GenServer.call(listener, :sockname)

  @doc """
  Returns the handshake counts of `Quicx.stats/1`, plus `:connections`, the number
  of handlers running now. At `:max_connections`, new clients are turned away.
  """
  @spec stats(GenServer.server()) :: Quicx.result(map())
  def stats(listener), do: GenServer.call(listener, :stats)

  @doc "Atomically reloads the listener's TLS certificates without dropping active connections."
  @spec reload_certs(GenServer.server(), keyword()) :: Quicx.status()
  def reload_certs(listener, opts) do
    # Runs in the caller, so a slow disk holds up neither the listener nor a
    # longer `:timeout`.
    listener |> GenServer.call(:endpoint) |> Quicx.reload_certs(opts)
  end

  @impl true
  def init(opts) do
    Process.flag(:trap_exit, true)

    with true <- Keyword.keyword?(opts),
         {:ok, opts} <-
           Keyword.validate(opts, [
             :port,
             :transport,
             :handler,
             :name,
             :handler_arg,
             acceptors: 4,
             max_connections: 1024,
             early_data: false,
             drain_timeout: 5000,
             stats_interval: 10_000,
             shutdown_timeout: @shutdown_timeout,
             close_codes: []
           ]),
         n = opts[:acceptors],
         max = opts[:max_connections],
         handler = opts[:handler],
         early_data = opts[:early_data],
         shutdown_timeout = opts[:shutdown_timeout],
         true <-
           n in 1..256 and max in 1..100_000 and is_boolean(early_data) and
             Options.timeout?(shutdown_timeout) and Options.timeout?(opts[:drain_timeout]) and
             valid_interval?(opts[:stats_interval]) and is_atom(handler) and
             Code.ensure_loaded?(handler) and function_exported?(handler, :handle_connection, 2) and
             Keyword.keyword?(opts[:transport]),
         {:ok, codes} <- close_codes(opts[:close_codes]),
         # Covers handlers that are killed, which can't close anything themselves.
         transport = Keyword.put_new(opts[:transport], :exit_code, codes.crashed),
         transport =
           if(early_data, do: Keyword.put_new(transport, :early_data, true), else: transport),
         {:ok, e} <- Quicx.listen(opts[:port], transport),
         # Kept apart, so that acceptors never compete with handlers for a place.
         {:ok, acceptor_sup} <- Task.Supervisor.start_link(),
         {:ok, sup} <- Task.Supervisor.start_link(max_children: max) do
      state = %{
        endpoint: e,
        supervisor: sup,
        acceptor_supervisor: acceptor_sup,
        handler: handler,
        arg: opts[:handler_arg],
        early_data: early_data,
        shutdown_timeout: shutdown_timeout,
        drain_timeout: opts[:drain_timeout],
        codes: codes,
        stopping: :atomics.new(1, []),
        stats_interval: opts[:stats_interval],
        name: opts[:name] || self(),
        acceptors: %{}
      }

      schedule_stats(state)

      {:ok, Enum.reduce(1..n, state, fn _, acc -> start_acceptor(acc) end)}
    else
      false -> {:stop, :invalid_options}
      {:error, reason} when is_list(reason) -> {:stop, :invalid_options}
      {:error, reason} -> {:stop, reason}
    end
  end

  @impl true
  def handle_call(:sockname, _, state), do: {:reply, Quicx.sockname(state.endpoint), state}

  def handle_call(:stats, _, state), do: {:reply, read_stats(state), state}

  def handle_call(:endpoint, _, state), do: {:reply, state.endpoint, state}

  @impl true
  def handle_info({:DOWN, ref, :process, _, {:shutdown, :endpoint_closed}}, state)
      when is_map_key(state.acceptors, ref),
      do: {:stop, :endpoint_closed, state}

  def handle_info({:DOWN, ref, :process, _, _}, %{acceptors: acc} = state)
      when is_map_key(acc, ref) do
    {:noreply, start_acceptor(%{state | acceptors: Map.delete(acc, ref)})}
  end

  def handle_info(:stats, state) do
    with {:ok, stats} <- read_stats(state) do
      :telemetry.execute([:quicx, :listener, :stats], stats, %{listener: state.name})
    end

    schedule_stats(state)
    {:noreply, state}
  end

  def handle_info(
        {:EXIT, pid, reason},
        %{supervisor: sup, acceptor_supervisor: acceptors} = state
      )
      when pid in [sup, acceptors],
      do: {:stop, reason, state}

  def handle_info(_, state), do: {:noreply, state}

  @impl true
  def terminate(reason, state) do
    %{endpoint: e, codes: codes} = state
    # Acceptors first. One may still be handing over its last connection.
    sups = Enum.filter([state.acceptor_supervisor, state.supervisor], &Process.alive?/1)
    :atomics.put(state.stopping, 1, 1)

    if graceful?(reason) do
      _ = Quicx.stop_accepting(e, codes.shutdown, @stopping)
      deadline = deadline(state.shutdown_timeout)
      Enum.each(sups, &await_children(&1, deadline))
    end

    _ = Quicx.close(e, codes.shutdown, @stopping)
    # Their children are killed, so this is quick.
    Enum.each(sups, &Supervisor.stop(&1, :shutdown))
  end

  defp graceful?(reason), do: reason in [:normal, :shutdown] or match?({:shutdown, _}, reason)

  defp deadline(:infinity), do: :infinity
  defp deadline(ms), do: System.monotonic_time(:millisecond) + ms

  defp await_children(sup, deadline) do
    refs = sup |> Task.Supervisor.children() |> Enum.map(&Process.monitor/1)
    Enum.all?(refs, &down?(&1, deadline))
  end

  defp down?(ref, deadline) do
    left =
      if deadline == :infinity,
        do: :infinity,
        else: max(deadline - System.monotonic_time(:millisecond), 0)

    receive do
      {:DOWN, ^ref, _, _, _} -> true
    after
      left -> false
    end
  end

  defp close_codes(codes) do
    with true <- Keyword.keyword?(codes),
         {:ok, codes} <- Keyword.validate(codes, @close_codes),
         true <- Enum.all?(codes, fn {_, code} -> Options.code?(code) end) do
      {:ok, Map.new(codes)}
    else
      _ -> false
    end
  end

  defp read_stats(%{endpoint: e, supervisor: sup}) do
    with {:ok, stats} <- Quicx.stats(e) do
      {:ok, Map.put(stats, :connections, DynamicSupervisor.count_children(sup).active)}
    end
  end

  defp valid_interval?(ms), do: is_nil(ms) or (is_integer(ms) and ms in 1..4_294_967_295)

  defp schedule_stats(%{stats_interval: nil}), do: :ok
  defp schedule_stats(%{stats_interval: ms}), do: Process.send_after(self(), :stats, ms)

  defp start_acceptor(state) do
    %{endpoint: e, supervisor: sup, early_data: early_data} = state
    serve = Map.take(state, [:handler, :arg, :drain_timeout, :codes, :stopping])

    {:ok, pid} =
      Task.Supervisor.start_child(
        state.acceptor_supervisor,
        fn -> accept_loop(e, sup, serve, early_data) end,
        shutdown: :brutal_kill
      )

    %{state | acceptors: Map.put(state.acceptors, Process.monitor(pid), pid)}
  end

  defp accept_loop(e, sup, serve, early_data) do
    result = if early_data, do: Quicx.accept_0rtt(e, 5000), else: Quicx.accept(e, 5000)

    case result do
      {:ok, c} -> handoff(c, sup, serve)
      {:error, :closed} -> exit({:shutdown, :endpoint_closed})
      {:error, _} -> :ok
    end

    accept_loop(e, sup, serve, early_data)
  end

  defp handoff(c, sup, serve) do
    case Task.Supervisor.start_child(sup, fn -> serve(serve) end, shutdown: :brutal_kill) do
      {:ok, pid} ->
        case Quicx.controlling_process(c, pid) do
          :ok ->
            send(pid, {:serve, c})

          _ ->
            Process.exit(pid, :kill)
            Quicx.close(c)
        end

      {:error, :max_children} ->
        :telemetry.execute([:quicx, :listener, :rejected], %{count: 1}, %{
          reason: :max_connections
        })

        Quicx.close(c, serve.codes.full, "server full")

      {:error, _} ->
        Quicx.close(c)
    end
  end

  defp serve(%{codes: codes} = state) do
    receive do
      {:serve, c} ->
        try do
          state.handler.handle_connection(c, state.arg)
        catch
          kind, reason ->
            if kind == :exit and graceful?(reason),
              do: Quicx.close(c, codes.normal, ""),
              else: Quicx.close(c, codes.crashed, "internal error")

            :erlang.raise(kind, reason, __STACKTRACE__)
        else
          _ ->
            _ = Quicx.drain(c, state.drain_timeout)

            if :atomics.get(state.stopping, 1) == 1,
              do: Quicx.close(c, codes.shutdown, @stopping),
              else: Quicx.close(c, codes.normal, "")
        end
    after
      5000 -> :timeout
    end
  end
end
