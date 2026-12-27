defmodule Quicx.Native do
  @moduledoc false
  @version Mix.Project.config()[:version]
  @repo Mix.Project.config()[:package][:links]["GitHub"]
  use RustlerPrecompiled,
    otp_app: :quicx,
    crate: "quicx_native",
    base_url: System.get_env("QUICX_ARTIFACT_URL", "#{@repo}/releases/download/v#{@version}"),
    version: @version,
    targets: Mix.Project.config()[:quicx_targets],
    nif_versions: ["2.16"],
    force_build: System.get_env("QUICX_BUILD") in ["true", "1"],
    mode: if(Mix.env() == :prod, do: :release, else: :debug)

  def version, do: :erlang.nif_error(:nif_not_loaded)
  def capabilities, do: :erlang.nif_error(:nif_not_loaded)
  def new_session_store(_capacity), do: :erlang.nif_error(:nif_not_loaded)

  def start(_workers, _max_blocking_threads, _max_dns_lookups),
    do: :erlang.nif_error(:nif_not_loaded)

  def shutdown, do: :erlang.nif_error(:nif_not_loaded)
  def query(_op, _resource), do: :erlang.nif_error(:nif_not_loaded)

  def submit(_ref, _op, _resource, _config, _arg, _data, _timeout, _target),
    do: :erlang.nif_error(:nif_not_loaded)
end
