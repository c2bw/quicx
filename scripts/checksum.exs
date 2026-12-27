assets = Path.wildcard("tmp/assets/*.so.tar.gz")
true = assets != []

checksums =
  Map.new(assets, fn path ->
    hash = :crypto.hash(:sha256, File.read!(path)) |> Base.encode16(case: :lower)
    {Path.basename(path), "sha256:" <> hash}
  end)

File.write!("checksum-Elixir.Quicx.Native.exs", inspect(checksums, pretty: true) <> "\n")
