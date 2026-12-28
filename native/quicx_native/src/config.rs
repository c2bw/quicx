use super::*;
use closing::{Closing, ExemptFactory};
use padding::LoneAcks;
use quinn::{
    ClientConfig, IdleTimeout, QlogStream, ServerConfig, TransportConfig,
    congestion::{BbrConfig, ControllerFactory, CubicConfig, NewRenoConfig},
    crypto::{
        self,
        rustls::{QuicClientConfig, QuicServerConfig},
    },
};
use rustls::{KeyLog, KeyLogFile};
use session::Watched;
use std::fs::OpenOptions;
use std::io::Write;
use std::net::SocketAddr;
use tls::{ByteBuf, CertBundle, CertInput, CertResolver, VerifyClient, VerifyMode};

#[derive(NifUnitEnum, Clone, Copy, PartialEq)]
pub enum CongestionControl {
    Cubic,
    Bbr,
    NewReno,
}

#[derive(Debug)]
struct PathKeyLog(Mutex<std::fs::File>);

impl KeyLog for PathKeyLog {
    fn log(&self, label: &str, client_random: &[u8], secret: &[u8]) {
        let mut line =
            String::with_capacity(label.len() + 3 + (client_random.len() + secret.len()) * 2);
        line.push_str(label);
        line.push(' ');
        for byte in client_random {
            let _ = std::fmt::Write::write_fmt(&mut line, format_args!("{byte:02x}"));
        }
        line.push(' ');
        for byte in secret {
            let _ = std::fmt::Write::write_fmt(&mut line, format_args!("{byte:02x}"));
        }
        line.push('\n');
        if let Ok(mut file) = self.0.lock() {
            let _ = file.write_all(line.as_bytes());
            let _ = file.flush();
        }
    }
}

#[derive(NifMap)]
pub struct Config {
    pub host: String,
    pub port: u16,
    pub server_name: String,
    ip: String,
    certfile: Option<String>,
    keyfile: Option<String>,
    cacertfile: Option<String>,
    cert: Option<ByteBuf>,
    key: Option<ByteBuf>,
    cacerts: Option<ByteBuf>,
    sni_certs: Vec<CertInput>,
    verify: VerifyMode,
    verify_client: VerifyClient,
    verify_cert_hashes: Vec<ByteBuf>,
    alpn: Vec<ByteBuf>,
    pub datagrams: bool,
    datagram_buffer: usize,
    recbuf: usize,
    sndbuf: usize,
    /// Sent to peers when a connection's owner exits without closing it.
    pub exit_code: u64,
    pub chunk_size: usize,
    max_uni_streams: u16,
    max_bidi_streams: u16,
    stream_window: u32,
    connection_window: u32,
    max_idle_timeout: Option<u32>,
    keep_alive_interval: Option<u32>,
    congestion_control: CongestionControl,
    /// Size of every UDP datagram that carries application data.
    padding: Option<u16>,
    keylog_env: bool,
    keylog_path: Option<String>,
    pub early_data: bool,
    session_store: Option<ResourceArc<tls::SessionStore>>,
    handshake_timeout: u32,
    max_pending_handshakes: usize,
    retry: backlog::RetryMode,
    qlog: Option<String>,
    qlog_max_bytes: usize,
    qlog_max_files: usize,
}
impl Config {
    pub fn bind_addr(&self) -> Result<SocketAddr, Atom> {
        Ok(SocketAddr::new(
            self.ip.parse().map_err(|_| invalid_options())?,
            self.port,
        ))
    }

    pub fn buffers(&self) -> socket::Buffers {
        socket::Buffers {
            recv: self.recbuf,
            send: self.sndbuf,
        }
    }

    pub fn limits(&self) -> backlog::Limits {
        backlog::Limits {
            max: self.max_pending_handshakes,
            timeout: Duration::from_millis(self.handshake_timeout.into()),
            retry: self.retry,
            // 0.5-RTT data would reach clients that haven't authenticated yet.
            early: self.early_data && self.verify_client == VerifyClient::None,
            early_data: self.early_data,
        }
    }

    pub fn optional_ip(&self) -> Result<Option<std::net::IpAddr>, Atom> {
        if self.ip.is_empty() {
            Ok(None)
        } else {
            self.ip.parse().map(Some).map_err(|_| invalid_options())
        }
    }

    pub fn cert_bundle(&self) -> Result<CertBundle, Failure> {
        tls::load_bundle(
            self.certfile.as_deref(),
            self.cert.as_ref().map(|b| b.0.as_slice()),
            self.keyfile.as_deref(),
            self.key.as_ref().map(|b| b.0.as_slice()),
            &self.sni_certs,
        )
    }

    fn qlog_sink(&self) -> Result<Option<qlog::Sink>, Atom> {
        self.qlog
            .as_deref()
            .map(|path| qlog::Sink::open(path, self.qlog_max_bytes, self.qlog_max_files))
            .transpose()
    }

    fn transport(
        &self,
        qlog: Option<QlogStream>,
        closing: &Closing,
        lone_acks: Arc<LoneAcks>,
    ) -> Arc<TransportConfig> {
        let mut t = TransportConfig::default();
        t.max_concurrent_uni_streams(self.max_uni_streams.into())
            .max_concurrent_bidi_streams(self.max_bidi_streams.into())
            .stream_receive_window(self.stream_window.into())
            .receive_window(self.connection_window.into())
            .send_window(self.connection_window.into())
            .datagram_receive_buffer_size(self.datagrams.then_some(self.datagram_buffer))
            .datagram_send_buffer_size(self.datagram_buffer)
            .max_idle_timeout(
                self.max_idle_timeout
                    .map(|ms| IdleTimeout::try_from(Duration::from_millis(ms.into())).unwrap()),
            )
            .keep_alive_interval(
                self.keep_alive_interval
                    .map(|ms| Duration::from_millis(ms.into())),
            );
        t.qlog_stream(qlog);
        if let Some(size) = self.padding {
            // Quinn pads to the MTU, except for loss probes larger than the minimum
            // MTU. One fixed size leaves no exception.
            t.pad_to_mtu(true)
                .initial_mtu(size)
                .min_mtu(size)
                .mtu_discovery_config(None);
        }
        let inner: Arc<dyn ControllerFactory + Send + Sync> = match self.congestion_control {
            CongestionControl::Cubic => Arc::new(CubicConfig::default()),
            CongestionControl::Bbr => Arc::new(BbrConfig::default()),
            CongestionControl::NewReno => Arc::new(NewRenoConfig::default()),
        };
        t.congestion_controller_factory(Arc::new(ExemptFactory {
            inner,
            endpoint: closing.clone(),
            lone_acks,
        }));
        Arc::new(t)
    }

    fn protocols(&self) -> Vec<Vec<u8>> {
        self.alpn.iter().map(|b| b.0.clone()).collect()
    }

    fn key_log(&self) -> Result<Option<Arc<dyn KeyLog>>, Failure> {
        if let Some(path) = &self.keylog_path {
            let mut opts = OpenOptions::new();
            opts.create(true).append(true);
            #[cfg(unix)]
            {
                use std::os::unix::fs::OpenOptionsExt;
                opts.mode(0o600);
            }
            let file = opts.open(path).map_err(|_| Failure::Tls(keylog()))?;
            return Ok(Some(Arc::new(PathKeyLog(Mutex::new(file)))));
        }
        if self.keylog_env {
            return Ok(Some(Arc::new(KeyLogFile::new())));
        }
        Ok(None)
    }

    pub fn server(
        &self,
        closing: &Closing,
    ) -> Result<(ServerConfig, SocketAddr, Arc<CertResolver>), Failure> {
        let addr = self.bind_addr()?;
        let resolver = Arc::new(CertResolver::new(self.cert_bundle()?));
        let mut crypto = tls::build_server_crypto(
            resolver.clone(),
            self.verify_client,
            self.cacertfile.as_deref(),
            self.cacerts.as_ref().map(|b| b.0.as_slice()),
        )?;
        crypto.alpn_protocols = self.protocols();
        if self.early_data {
            crypto.max_early_data_size = u32::MAX;
        }
        if let Some(log) = self.key_log()? {
            crypto.key_log = log;
        }
        let mut cfg = ServerConfig::with_crypto(Arc::new(
            QuicServerConfig::try_from(crypto).map_err(|_| internal())?,
        ));
        cfg.transport_config(self.transport(None, closing, Arc::default()));
        Ok((cfg, addr, resolver))
    }

    pub fn client(&self) -> Result<Arc<dyn crypto::ClientConfig>, Failure> {
        let mut crypto = tls::build_client_crypto(
            self.verify,
            &self.verify_cert_hashes,
            self.cacertfile.as_deref(),
            self.cacerts.as_ref().map(|b| b.0.as_slice()),
            self.certfile.as_deref(),
            self.cert.as_ref().map(|b| b.0.as_slice()),
            self.keyfile.as_deref(),
            self.key.as_ref().map(|b| b.0.as_slice()),
            self.session_store.as_ref(),
            self.early_data,
        )?;
        crypto.alpn_protocols = self.protocols();
        if let Some(log) = self.key_log()? {
            crypto.key_log = log;
        }
        let crypto = QuicClientConfig::try_from(crypto).map_err(|_| internal())?;
        Ok(Arc::new(crypto))
    }
}

/// Logs and padding belong to one connection, so those connections each need
/// their own copy of the configuration.
#[derive(Clone)]
pub struct PerPeer<T> {
    base: T,
    pub cfg: Arc<Config>,
    sink: Option<qlog::Sink>,
    closing: Closing,
}

impl<T> PerPeer<T> {
    pub fn new(base: T, cfg: Arc<Config>, closing: Closing) -> Result<Self, Atom> {
        let sink = cfg.qlog_sink()?;
        Ok(Self {
            base,
            cfg,
            sink,
            closing,
        })
    }

    fn log(&self, role: &str, peer: SocketAddr) -> Option<QlogStream> {
        self.sink.as_ref().and_then(|sink| sink.start(role, peer))
    }
}

impl PerPeer<Arc<dyn crypto::ClientConfig>> {
    pub fn config(&self, peer: SocketAddr) -> ClientConfig {
        let lone_acks = Arc::<LoneAcks>::default();
        let tls = Arc::new(Watched {
            inner: self.base.clone(),
            lone_acks: self.cfg.padding.map(|_| lone_acks.clone()),
        });
        let log = self.log("client", peer);
        let mut config = ClientConfig::new(tls);
        config.transport_config(self.cfg.transport(log, &self.closing, lone_acks));
        config
    }
}

impl PerPeer<ServerConfig> {
    /// For all connections that don't need a configuration of their own.
    pub fn shared(&self) -> ServerConfig {
        self.watched(None)
    }

    fn watched(&self, lone_acks: Option<Arc<LoneAcks>>) -> ServerConfig {
        let mut config = self.base.clone();
        config.crypto = Arc::new(Watched {
            inner: config.crypto,
            lone_acks,
        });
        config
    }

    /// `None` keeps the shared configuration.
    pub fn config(&self, peer: SocketAddr) -> Option<Arc<ServerConfig>> {
        let log = self.log("server", peer);
        if log.is_none() && self.cfg.padding.is_none() {
            return None;
        }
        let lone_acks = Arc::<LoneAcks>::default();
        let mut config = self.watched(self.cfg.padding.map(|_| lone_acks.clone()));
        config.transport_config(self.cfg.transport(log, &self.closing, lone_acks));
        Some(Arc::new(config))
    }
}
