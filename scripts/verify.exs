[archive] = System.argv()
{:ok, outer} = :erl_tar.extract(String.to_charlist(archive), [:memory])
{_, contents} = List.keyfind(outer, ~c"contents.tar.gz", 0)
{:ok, files} = :erl_tar.extract({:binary, contents}, [:compressed, :memory])

for {filename, bytes} <- files do
  path = List.to_string(filename)
  unless File.read!(path) == bytes, do: raise("Archive differs from #{path}")
end

{checksums, _} = Code.eval_file("checksum-Elixir.Quicx.Native.exs")

Mix.start()
Code.require_file("mix.exs")
project = Mix.Project.config()

expected_names =
  for target <- project[:quicx_targets],
      do: "libquicx_native-v#{project[:version]}-nif-2.16-#{target}.so.tar.gz"

missing = expected_names -- Map.keys(checksums)
[] = Map.keys(checksums) -- expected_names

if missing != [] do
  if System.get_env("QUICX_REQUIRE_ALL") == "true",
    do: raise("Missing release artifacts: #{inspect(missing)}")

  IO.puts("Local subset. Missing #{inspect(missing)}")
end

for {asset, digest} <- checksums do
  bytes = File.read!(Path.join("tmp/assets", asset))
  expected = "sha256:" <> Base.encode16(:crypto.hash(:sha256, bytes), case: :lower)
  unless expected == digest, do: raise("Mismatched digest for #{asset}")
  {:ok, members} = :erl_tar.table({:binary, bytes}, [:compressed])
  library = String.replace_suffix(asset, ".tar.gz", "")

  true =
    Enum.sort(Enum.map(members, &to_string/1)) == Enum.sort([library, "THIRD_PARTY_NOTICES.txt"])
end

IO.puts("Verified #{length(files)} package files and #{map_size(checksums)} native artifacts")
