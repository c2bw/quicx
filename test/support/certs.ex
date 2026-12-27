defmodule Quicx.Certs do
  def create(ca \\ "LoopbackCA") do
    dir =
      Path.join(System.tmp_dir!(), "quicx-" <> Base.url_encode64(:crypto.strong_rand_bytes(12)))

    File.mkdir!(dir)
    File.chmod!(dir, 0o700)

    try do
      File.write!(
        Path.join(dir, "ext"),
        "subjectAltName=DNS:localhost\nextendedKeyUsage=serverAuth\n"
      )

      # OpenSSL 1.1.1 repeats extensions that its own configuration also sets.
      File.write!(Path.join(dir, "ca.cnf"), """
      [req]
      distinguished_name=dn
      x509_extensions=ca
      [dn]
      [ca]
      basicConstraints=critical,CA:TRUE
      """)

      for args <- [
            ~w(req -x509 -config ca.cnf -newkey ec -pkeyopt ec_paramgen_curve:prime256v1 -pkeyopt ec_param_enc:named_curve -nodes -days 2 -subj /CN=#{ca} -keyout ca.key -out ca.pem),
            ~w(req -newkey ec -pkeyopt ec_paramgen_curve:prime256v1 -pkeyopt ec_param_enc:named_curve -nodes -subj /CN=localhost -keyout key.pem -out server.csr),
            ~w(x509 -req -sha256 -in server.csr -CA ca.pem -CAkey ca.key -CAcreateserial -days 2 -extfile ext -out cert.pem)
          ] do
        {_, 0} = System.cmd("openssl", args, cd: dir, stderr_to_stdout: true)
      end

      %{
        dir: dir,
        cafile: Path.join(dir, "ca.pem"),
        server: [
          certfile: Path.join(dir, "cert.pem"),
          keyfile: Path.join(dir, "key.pem"),
          alpn: ["echo/1"]
        ],
        client: [cacertfile: Path.join(dir, "ca.pem"), alpn: ["echo/1"]]
      }
    rescue
      e ->
        File.rm_rf!(dir)
        reraise e, __STACKTRACE__
    end
  end

  def issue_server(dir, name, host) do
    ext = "#{name}.ext"
    key = "#{name}.key"
    csr = "#{name}.csr"
    cert = "#{name}.pem"
    File.write!(Path.join(dir, ext), "subjectAltName=DNS:#{host}\nextendedKeyUsage=serverAuth\n")

    for args <- [
          ~w(req -newkey ec -pkeyopt ec_paramgen_curve:prime256v1 -pkeyopt ec_param_enc:named_curve -nodes -subj /CN=#{host} -keyout #{key} -out #{csr}),
          ~w(x509 -req -sha256 -in #{csr} -CA ca.pem -CAkey ca.key -CAcreateserial -days 2 -extfile #{ext} -out #{cert})
        ] do
      {_, 0} = System.cmd("openssl", args, cd: dir, stderr_to_stdout: true)
    end

    %{certfile: Path.join(dir, cert), keyfile: Path.join(dir, key)}
  end

  def issue_client(dir, name, cn \\ "client") do
    ext = "#{name}.ext"
    key = "#{name}.key"
    csr = "#{name}.csr"
    cert = "#{name}.pem"
    File.write!(Path.join(dir, ext), "extendedKeyUsage=clientAuth\n")

    for args <- [
          ~w(req -newkey ec -pkeyopt ec_paramgen_curve:prime256v1 -pkeyopt ec_param_enc:named_curve -nodes -subj /CN=#{cn} -keyout #{key} -out #{csr}),
          ~w(x509 -req -sha256 -in #{csr} -CA ca.pem -CAkey ca.key -CAcreateserial -days 2 -extfile #{ext} -out #{cert})
        ] do
      {_, 0} = System.cmd("openssl", args, cd: dir, stderr_to_stdout: true)
    end

    %{certfile: Path.join(dir, cert), keyfile: Path.join(dir, key)}
  end

  def der_and_sha256(cert_path) do
    [{:Certificate, der, :not_encrypted} | _] = :public_key.pem_decode(File.read!(cert_path))
    {der, :crypto.hash(:sha256, der)}
  end
end
