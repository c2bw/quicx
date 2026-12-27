// Independent publisher for the raw QUIC MoQ Lite draft-02 consumer test.
use moq_lite::{Origin, Server, Track};
use rustls::pki_types::{CertificateDer, PrivateKeyDer, pem::PemObject};
use std::sync::Arc;
use web_transport_quinn::{
    Session,
    http::StatusCode,
    proto::{ConnectRequest, ConnectResponse},
};

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let dir = std::path::PathBuf::from(std::env::args_os().nth(1).unwrap());
    let cert = CertificateDer::from_pem_file(dir.join("cert.pem"))?;
    let key = PrivateKeyDer::from_pem_file(dir.join("key.pem"))?;
    let mut tls = rustls::ServerConfig::builder_with_provider(Arc::new(
        rustls::crypto::aws_lc_rs::default_provider(),
    ))
    .with_protocol_versions(&[&rustls::version::TLS13])?
    .with_no_client_auth()
    .with_single_cert(vec![cert], key)?;
    tls.alpn_protocols = vec![b"moql".to_vec()];
    let config = quinn::ServerConfig::with_crypto(Arc::new(
        quinn::crypto::rustls::QuicServerConfig::try_from(tls)?,
    ));
    let endpoint = quinn::Endpoint::server(config, "127.0.0.1:0".parse()?)?;
    println!("{}", endpoint.local_addr()?.port());
    tokio::time::timeout(std::time::Duration::from_secs(15), async {
        let c = endpoint.accept().await.unwrap().await.unwrap();
        let raw = Session::raw(
            c,
            ConnectRequest::new(url::Url::parse("https://localhost/").unwrap()),
            ConnectResponse::new(StatusCode::OK),
        );
        let origin = Origin::produce();
        let mut broadcast = origin.producer.create_broadcast("room").unwrap();
        let mut video = broadcast.create_track(Track::new("video"));
        let mut group = video.append_group();
        group.write_frame(vec![0, 255, 1]);
        group.write_frame(vec![42; 4096]);
        group.close();
        let session = Server::new()
            .with_publish(origin.consumer)
            .accept(raw)
            .await
            .unwrap();
        let _ = session.closed().await;
    })
    .await?;
    Ok(())
}
