Code.require_file("../test/support/certs.ex", __DIR__)
Code.require_file("../examples/echo.exs", __DIR__)
ctx = Quicx.Certs.create()

try do
  :ok = Quicx.Echo.run(ctx.server, ctx.client)
  IO.puts("Verified echo passed")
after
  File.rm_rf!(ctx.dir)
end
