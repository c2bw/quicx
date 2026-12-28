# Runs mixed traffic for a long time and fails if anything keeps growing.
#
#     MIX_ENV=prod QUICX_BUILD=true mix run bench/soak.exs 3600 [samples.csv]
#
# SOAK_LEAK=memory, sockets or stuck misbehaves on purpose, to check that the test
# notices. Allow at least 120 seconds for a meaningful result.
Code.require_file("../test/support/certs.ex", __DIR__)

defmodule Quicx.Soak.Server do
  @moduledoc false
  @behaviour Quicx.Listener

  @impl true
  def handle_connection(conn, _) do
    streams = for _ <- 1..8, do: Task.async(fn -> serve(conn) end)
    datagrams(conn)
    Task.await_many(streams, :infinity)
  end

  defp datagrams(conn) do
    with {:ok, data} <- Quicx.recv_datagram(conn, :infinity) do
      _ = Quicx.send_datagram(conn, data)
      datagrams(conn)
    end
  end

  # The first byte says what to do with a stream.
  defp serve(conn) do
    with {:ok, stream} <- Quicx.accept_stream(conn, :infinity) do
      case Quicx.recv(stream, 1, 30_000) do
        {:ok, "e"} -> echo(stream)
        {:ok, "c"} -> exit(:crashed_on_purpose)
        # Leaves the writer blocked for a while.
        {:ok, "n"} -> Process.sleep(200) && Quicx.stop_sending(stream, 7)
        {:ok, "s"} -> Quicx.stop_sending(stream, 9)
        _ -> :ok
      end

      serve(conn)
    end
  end

  defp echo(stream) do
    case Quicx.recv(stream, 0, 30_000) do
      {:ok, data} -> with :ok <- Quicx.send(stream, data, 30_000), do: echo(stream)
      :eof -> Quicx.finish(stream)
      error -> error
    end
  end
end

defmodule Quicx.Soak.Client do
  @moduledoc false
  @scenarios ~w(short streams large datagrams active crash abandon untrusted
                resume shared unanswered blocked stopped limited listener)a

  def scenarios, do: @scenarios

  def short(env), do: with_connection(env, &echo(&1, :rand.uniform(2_000)))

  def large(env), do: with_connection(env, &echo(&1, 1_500_000))

  def streams(env) do
    with_connection(env, fn conn ->
      1..20
      |> Task.async_stream(
        fn i ->
          if rem(i, 5) == 0 do
            {:ok, s} = Quicx.open_stream(conn, :bidi, 30_000)
            :ok = Quicx.send(s, "eunfinished")
            :ok = Quicx.reset(s, i)
          else
            echo(conn, 5_000)
          end
        end,
        max_concurrency: 20,
        timeout: 60_000
      )
      |> Stream.run()
    end)
  end

  # Datagrams may be lost, so only their content is checked.
  def datagrams(env) do
    with_connection(env, fn conn ->
      for i <- 1..20, do: _ = Quicx.send_datagram(conn, "datagram #{i}")

      case Quicx.recv_datagram(conn, 500) do
        {:ok, data} -> "datagram " <> _ = data
        {:error, :timeout} -> :ok
      end
    end)
  end

  def active(env) do
    with_connection(env, fn conn ->
      :ok = Quicx.setopts(conn, notify_close: true)
      {:ok, s} = Quicx.open_stream(conn, :bidi)
      :ok = Quicx.setopts(s, active: 100)
      :ok = Quicx.send(s, "ehello", fin: true)
      "hello" = collect(s, "")
      # Leaves demand armed on an idle stream.
      {:ok, idle} = Quicx.open_stream(conn, :bidi)
      :ok = Quicx.setopts(idle, active: :once)
    end)
  end

  def crash(env) do
    with_connection(env, fn conn ->
      {:ok, s} = Quicx.open_stream(conn, :bidi)
      # Finished, or collecting the unused handle could reset it before it is read.
      _ = Quicx.send(s, "c", fin: true)
      {:ok, {:peer_closed, 1, _}} = Quicx.wait_closed(conn, 30_000)
    end)
  end

  # Dies without closing anything.
  def abandon(env) do
    {pid, ref} =
      spawn_monitor(fn ->
        {:ok, conn} = connect(env)
        {:ok, s} = Quicx.open_stream(conn, :bidi)
        {:ok, _} = Quicx.send_async(s, ["e", :binary.copy("x", 200_000)])
        Process.exit(self(), :kill)
      end)

    receive do
      {:DOWN, ^ref, _, ^pid, :killed} -> :ok
    end
  end

  def untrusted(env) do
    {:error, {:tls, _}} = Quicx.connect("localhost", env.port, env.other.client)
  end

  def resume(env) do
    opts = env.ctx.client ++ [session_store: env.store, timeout: 30_000]
    {:ok, conn, _} = Quicx.connect_0rtt("localhost", env.port, opts)
    {:ok, _} = Quicx.wait_handshake(conn, 30_000)
    echo(conn, 100)
    :ok = Quicx.close(conn)
  end

  def shared(env) do
    {:ok, client} = Quicx.open_client()

    conns =
      for _ <- 1..3 do
        {:ok, conn} =
          Quicx.connect(client, "127.0.0.1", env.port, [
            {:server_name, "localhost"},
            {:timeout, 30_000} | env.ctx.client
          ])

        conn
      end

    Enum.each(conns, &echo(&1, 100))
    {:ok, _} = Quicx.migrate(client)
    Enum.each(conns, &echo(&1, 100))
    :ok = Quicx.close(client)
  end

  def unanswered(env) do
    opts = env.ctx.client ++ [server_name: "localhost", timeout: 50]
    {:error, :timeout} = Quicx.connect("127.0.0.1", env.silent, opts)
  end

  # The peer stops a stream that may already have been delivered.
  def stopped(env) do
    with_connection(env, fn conn ->
      {:ok, s} = Quicx.open_stream(conn, :bidi)
      :ok = Quicx.setopts(s, notify_stop: true)
      :ok = Quicx.send(s, "s", fin: true)

      receive do
        {:quicx, ^s, {:stopped, 9}} -> :ok
      after
        30_000 -> exit(:no_stop)
      end

      # Leaves a notification armed.
      {:ok, idle} = Quicx.open_stream(conn, :bidi)
      :ok = Quicx.setopts(idle, notify_stop: true)
    end)
  end

  # The server allows one unidirectional stream, and many bidirectional ones.
  def limited(env) do
    with_connection(env, fn conn ->
      {:ok, first} = Quicx.open_stream(conn, :uni)
      {:error, :timeout} = Quicx.open_stream(conn, :uni, 50)
      echo(conn, 100)
      :ok = Quicx.reset(first, 0)
    end)
  end

  def blocked(env) do
    with_connection(env, fn conn ->
      {:ok, s} = Quicx.open_stream(conn, :bidi)
      data = ["n", :binary.copy("x", 6_000_000)]
      {:error, {:partial, _, _}} = Quicx.send(s, data, 100)
      _ = Quicx.reset(s, 1)
    end)
  end

  def listener(env) do
    {:ok, pid} = Quicx.Listener.start_link(Quicx.Soak.listener(env.ctx, shutdown_timeout: 100))
    {:ok, {_, port}} = Quicx.Listener.sockname(pid)
    {:ok, conn} = connect(%{env | port: port})
    echo(conn, 100)
    :ok = Quicx.Listener.reload_certs(pid, Keyword.take(env.ctx.server, [:certfile, :keyfile]))
    :ok = GenServer.stop(pid)
    {:ok, {:peer_closed, 3, _}} = Quicx.wait_closed(conn, 30_000)
    :ok = Quicx.close(conn)
  end

  # One connection that stays open for the whole run.
  def steady(env, conn, n) do
    echo(conn, if(rem(n, 200) == 0, do: 1_000_000, else: :rand.uniform(4_000)))
    if rem(n, 500) == 0, do: {:ok, _} = Quicx.migrate(conn)
    Quicx.Soak.count(:steady)
    Process.sleep(20)
    steady(env, conn, n + 1)
  end

  def connect(env),
    do: Quicx.connect("localhost", env.port, env.ctx.client ++ [timeout: 30_000])

  defp with_connection(env, fun) do
    {:ok, conn} = connect(env)
    fun.(conn)
    :ok = Quicx.close(conn)
  end

  defp echo(conn, size) do
    data = :crypto.strong_rand_bytes(size)
    {:ok, s} = Quicx.open_stream(conn, :bidi, 30_000)
    {:ok, ref} = Quicx.send_async(s, ["e", data], fin: true, timeout: 60_000)
    true = read(s, []) == data

    receive do
      {:quicx_reply, ^ref, :ok} -> :ok
    end
  end

  defp read(s, acc) do
    case Quicx.recv(s, 0, 60_000) do
      {:ok, bytes} -> read(s, [acc | bytes])
      :eof -> IO.iodata_to_binary(acc)
    end
  end

  defp collect(s, acc) do
    receive do
      {:quicx, ^s, {:data, bytes}} -> collect(s, acc <> bytes)
      {:quicx, ^s, :finished} -> acc
    after
      30_000 -> {:missing, acc}
    end
  end
end

defmodule Quicx.Soak do
  @moduledoc false
  alias Quicx.Soak.Client

  @steady 8
  @columns ~w(seconds operations failures rss_mb beam_mb sockets_and_files threads processes pending)a
  # How much each value may grow after the warm-up: a share plus a fixed amount.
  @limits [
    rss_mb: {0.10, 24},
    beam_mb: {0.10, 12},
    sockets_and_files: {0.10, 10},
    threads: {0.10, 10},
    processes: {0.10, 25},
    pending: {0.10, 25}
  ]

  def main(seconds, csv) do
    :logger.set_primary_config(:level, :none)
    :ets.new(__MODULE__, [:named_table, :public, write_concurrency: true])
    ctx = Quicx.Certs.create()
    other = Quicx.Certs.create()

    try do
      run(ctx, other, seconds, csv)
    after
      File.rm_rf!(ctx.dir)
      File.rm_rf!(other.dir)
    end
  end

  def listener(ctx, opts \\ []) do
    transport = ctx.server ++ [max_uni_streams: 1]
    [port: 0, handler: Quicx.Soak.Server, early_data: true, transport: transport] ++ opts
  end

  def count(key), do: :ets.update_counter(__MODULE__, key, 1, {key, 0})

  defp run(ctx, other, seconds, csv) do
    {:ok, udp} = :gen_udp.open(0, ip: {127, 0, 0, 1}, active: false)
    {:ok, silent} = :inet.port(udp)
    probe = probe(ctx)
    before = measure(probe, 0)

    # All traffic runs both ways, since padding tracks packets per connection.
    envs =
      for padding <- [nil, 1200] do
        padded = [padding: padding]
        ctx = %{ctx | server: ctx.server ++ padded, client: ctx.client ++ padded}
        {:ok, listener} = Quicx.Listener.start_link(listener(ctx))
        {:ok, {_, port}} = Quicx.Listener.sockname(listener)
        {:ok, store} = Quicx.new_session_store()

        %{
          ctx: ctx,
          other: other,
          listener: listener,
          port: port,
          silent: silent,
          store: store,
          padded: padding != nil
        }
      end

    listeners = Enum.map(envs, & &1.listener)

    workers =
      for(i <- 1..@steady, do: spawn_link(fn -> steady(Enum.at(envs, rem(i, 2))) end)) ++
        for _ <- 1..min(System.schedulers_online(), 8), do: spawn_link(fn -> churn(envs) end)

    IO.puts("Soaking for #{seconds} s on #{:erlang.system_info(:system_architecture)}")
    File.write!(csv, Enum.join(@columns, ",") <> "\n")
    samples = sample(seconds, probe, listeners, ctx, csv)

    for pid <- workers do
      Process.unlink(pid)
      Process.exit(pid, :shutdown)
    end

    Enum.each(listeners, &(:ok = GenServer.stop(&1)))
    left = settle(probe, before, 60)
    report(samples, before, left)
  end

  defp steady(env) do
    supervised(:steady, :infinity, fn ->
      {:ok, conn} = Client.connect(env)
      Client.steady(env, conn, 1)
    end)

    steady(env)
  end

  defp churn(envs) do
    env = Enum.random(envs)
    name = Enum.random(Client.scenarios())
    supervised(name, 120_000, fn -> apply(Client, name, [env]) end)
    leak(System.get_env("SOAK_LEAK"))
    if env.padded, do: count(:padded)
    churn(envs)
  end

  # Each run gets its own process, so that nothing it held survives it.
  defp supervised(name, timeout, fun) do
    parent = self()
    started = System.monotonic_time(:second)

    {pid, ref} =
      spawn_monitor(fn ->
        watch(parent)
        fun.()
      end)

    receive do
      {:DOWN, ^ref, _, _, :normal} ->
        count(name)

      {:DOWN, ^ref, _, _, reason} ->
        # Calls give up after 30 seconds or more, and nothing here takes that long.
        waited = System.monotonic_time(:second) - started
        if name != :steady and waited >= 25, do: count(:stuck)
        failed(name, reason)
    after
      timeout ->
        count(:stuck)
        failed(name, {:stuck, Process.info(pid, :current_stacktrace)})
        Process.exit(pid, :kill)
    end
  end

  # Ends the calling process when its worker is stopped.
  defp watch(parent) do
    child = self()

    spawn(fn ->
      parent_ref = Process.monitor(parent)
      child_ref = Process.monitor(child)

      receive do
        {:DOWN, ^parent_ref, _, _, _} -> Process.exit(child, :kill)
        {:DOWN, ^child_ref, _, _, _} -> :ok
      end
    end)
  end

  defp failed(name, reason) do
    if name == :steady, do: count(:broken)

    if count(:failures) <= 20 do
      IO.puts("Failure in #{name}: #{String.slice(inspect(reason), 0, 600)}")
    end

    Process.sleep(100)
  end

  defp leak(nil), do: :ok

  defp leak("memory"),
    do: :ets.insert(__MODULE__, {{:leak, make_ref()}, :crypto.strong_rand_bytes(100_000)})

  defp leak("stuck"), do: supervised(:sleep, 1_000, fn -> Process.sleep(:infinity) end)

  defp leak("sockets") do
    {:ok, client} = Quicx.open_client()
    Process.put(make_ref(), client)
  end

  defp sample(seconds, probe, listeners, ctx, csv) do
    start = System.monotonic_time(:second)
    interval = max(div(seconds, 600), 1)
    certs = Keyword.take(ctx.server, [:certfile, :keyfile])

    for i <- 1..div(seconds, interval) do
      Process.sleep(max((start + i * interval - System.monotonic_time(:second)) * 1000, 0))

      for listener <- listeners,
          do: :ok = Quicx.Listener.reload_certs(listener, certs ++ [timeout: 30_000])

      sample = measure(probe, System.monotonic_time(:second) - start)
      File.write!(csv, Enum.map_join(@columns, ",", &sample[&1]) <> "\n", [:append])
      if rem(i, max(div(seconds, interval * 20), 1)) == 0, do: IO.puts(line(sample))
      sample
    end
  end

  defp line(sample), do: Enum.map_join(@columns, "  ", &"#{&1}=#{sample[&1]}")

  # An idle connection that only serves to read the VM-wide call count.
  defp probe(ctx) do
    {:ok, listener} = Quicx.listen(0, ctx.server)
    {:ok, {_, port}} = Quicx.sockname(listener)
    opts = ctx.client ++ [keep_alive_interval: 5_000]
    {:ok, client} = Quicx.connect("localhost", port, opts)
    {:ok, server} = Quicx.accept(listener)
    {client, server, listener}
  end

  defp measure({conn, _, _}, seconds) do
    Enum.each(Process.list(), &:erlang.garbage_collect/1)
    totals = :ets.match_object(__MODULE__, {:_, :_}) |> Enum.filter(&is_atom(elem(&1, 0)))
    failures = Keyword.get(totals, :failures, 0)

    %{
      seconds: seconds,
      operations:
        totals
        |> Keyword.drop([:failures, :stuck, :broken, :padded])
        |> Keyword.values()
        |> Enum.sum(),
      failures: failures,
      rss_mb: div(rss_kb(), 1024),
      beam_mb: div(:erlang.memory(:total), 1_048_576),
      # Lists this process's own descriptors on Linux and macOS.
      sockets_and_files: length(File.ls!("/dev/fd")),
      threads: threads(),
      processes: length(Process.list()),
      pending: elem(Quicx.stats(conn), 1).pending_operations
    }
  end

  defp rss_kb do
    {out, 0} = System.cmd("ps", ["-o", "rss=", "-p", System.pid()])
    out |> String.trim() |> String.to_integer()
  end

  defp threads do
    case File.ls("/proc/self/task") do
      {:ok, tasks} ->
        length(tasks)

      _ ->
        {out, 0} = System.cmd("ps", ["-M", "-p", System.pid()])
        out |> String.split("\n", trim: true) |> length() |> Kernel.-(1)
    end
  end

  # Once traffic stops, everything it used has to go away.
  defp settle(probe, before, tries) do
    now = measure(probe, 0)

    left =
      for key <- [:sockets_and_files, :processes, :pending], do: {key, now[key] - before[key]}

    if tries == 0 or Enum.all?(left, fn {_, n} -> n <= 0 end) do
      left
    else
      Process.sleep(1_000)
      settle(probe, before, tries - 1)
    end
  end

  defp report(samples, before, left) do
    quarter = div(length(samples), 4)
    [_, second, third, fourth | _] = Enum.chunk_every(samples, max(quarter, 1))
    last = List.last(samples)

    rows =
      for {key, {share, fixed}} <- @limits do
        [a, b, c] = for part <- [second, third, fourth], do: median(part, key)
        allowed = a * share + fixed
        # Memory that has levelled off is not a leak, so it must still be rising.
        leaking? = c - a > allowed and c - b > (c - a) / 5
        {key, a, b, c, round(allowed), leaking?}
      end

    # Nothing disturbs these, so any failure is a hang or a lost connection.
    problems =
      for({key, a, _, c, _, true} <- rows, do: "#{key} kept growing, from #{a} to #{c}") ++
        for({key, n} <- left, n > 0, do: "#{n} #{key} left after traffic stopped") ++
        for({:stuck, n} <- :ets.lookup(__MODULE__, :stuck), do: "#{n} operations got stuck") ++
        for(
          {:broken, n} <- :ets.lookup(__MODULE__, :broken),
          do: "#{n} long-lived connections broke"
        ) ++
        if(last.operations == 0, do: ["no operation completed"], else: []) ++
        if(last.failures * 10_000 > last.operations,
          do: ["#{last.failures} of #{last.operations} operations failed"],
          else: []
        )

    counts =
      for name <- [:steady, :padded | Client.scenarios()],
          [{_, n}] <- [:ets.lookup(__MODULE__, name)] do
        "#{name} #{n}"
      end

    text = """
    ## Soak test: #{if problems == [], do: "passed", else: "FAILED"}

    #{last.seconds} seconds, #{last.operations} operations, #{last.failures} failures.
    #{Enum.map_join(problems, "\n", &"\n* **#{&1}**")}

    | Median | 2nd quarter | 3rd quarter | 4th quarter | Allowed growth |
    | --- | ---: | ---: | ---: | ---: |
    #{Enum.map_join(rows, "\n", fn {key, a, b, c, allowed, _} -> "| #{key} | #{a} | #{b} | #{c} | #{allowed} |" end)}

    Memory before any traffic: #{before.rss_mb} MB. Operations: #{Enum.join(counts, ", ")}.
    """

    IO.puts(text)
    if path = System.get_env("GITHUB_STEP_SUMMARY"), do: File.write!(path, text, [:append])
    if problems == [], do: :ok, else: :failed
  end

  defp median(samples, key) do
    values = samples |> Enum.map(& &1[key]) |> Enum.sort()
    Enum.at(values, div(length(values), 2))
  end
end

{seconds, csv} =
  case System.argv() do
    [seconds] -> {String.to_integer(seconds), "tmp/soak.csv"}
    [seconds, csv] -> {String.to_integer(seconds), csv}
  end

if Quicx.Soak.main(seconds, csv) == :failed, do: System.stop(1)
