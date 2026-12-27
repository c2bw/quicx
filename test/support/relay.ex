defmodule Quicx.Relay do
  @moduledoc false
  # Forwards one client's UDP packets with a fixed one-way delay.
  def start(server_port, delay) do
    parent = self()

    spawn_link(fn ->
      {:ok, socket} = :gen_udp.open(0, [:binary, active: true, ip: {127, 0, 0, 1}])
      {:ok, port} = :inet.port(socket)
      send(parent, {:relay_port, self(), port})
      loop(socket, server_port, nil, delay)
    end)

    receive do
      {:relay_port, _, port} -> port
    end
  end

  defp loop(socket, server, client, delay) do
    receive do
      {:udp, ^socket, _, ^server, data} ->
        Process.send_after(self(), {:out, client, data}, delay)
        loop(socket, server, client, delay)

      {:udp, ^socket, _, from, data} ->
        Process.send_after(self(), {:out, server, data}, delay)
        loop(socket, server, from, delay)

      {:out, to, data} ->
        :gen_udp.send(socket, {127, 0, 0, 1}, to, data)
        loop(socket, server, client, delay)
    end
  end
end
