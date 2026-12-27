defmodule Quicx.Relay do
  @moduledoc false
  # Forwards one client's UDP packets with a fixed one-way delay. `filter` sees
  # every datagram as it was sent, and drops it by returning false.
  def start(server_port, delay, filter \\ fn _from, _data -> true end) do
    parent = self()

    spawn_link(fn ->
      {:ok, socket} = :gen_udp.open(0, [:binary, active: true, ip: {127, 0, 0, 1}])
      {:ok, port} = :inet.port(socket)
      send(parent, {:relay_port, self(), port})
      loop(%{socket: socket, server: server_port, delay: delay, filter: filter}, nil)
    end)

    receive do
      {:relay_port, _, port} -> port
    end
  end

  defp loop(%{socket: socket, server: server} = relay, client) do
    receive do
      {:udp, ^socket, _, ^server, data} ->
        forward(relay, :server, client, data)
        loop(relay, client)

      {:udp, ^socket, _, from, data} ->
        forward(relay, :client, server, data)
        loop(relay, from)

      {:out, to, data} ->
        :gen_udp.send(socket, {127, 0, 0, 1}, to, data)
        loop(relay, client)
    end
  end

  defp forward(relay, from, to, data) do
    if relay.filter.(from, data), do: Process.send_after(self(), {:out, to, data}, relay.delay)
  end
end
