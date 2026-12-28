use super::*;
use rustls::{
    CertificateError, ClientConfig, DigitallySignedStruct, Error as TlsError, RootCertStore,
    ServerConfig, SignatureScheme,
    client::{
        ClientSessionMemoryCache, Resumption,
        danger::{HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier},
    },
    crypto::{CryptoProvider, aws_lc_rs, verify_tls12_signature, verify_tls13_signature},
    pki_types::{CertificateDer, PrivateKeyDer, ServerName, UnixTime, pem::PemObject},
    server::{ClientHello, ResolvesServerCert, WebPkiClientVerifier},
    sign::CertifiedKey,
};
use std::borrow::Cow;
use std::collections::HashMap;
use std::sync::RwLock;
use std::time::Instant;

/// Bounds client configurations retained by one session store.
const MAX_CACHED_CONFIGS: usize = 64;
/// How long changes to the system's trusted roots can go unnoticed.
const SYSTEM_ROOTS_TTL: Duration = Duration::from_secs(60);

#[derive(Clone)]
pub struct ByteBuf(pub Vec<u8>);

pub struct SessionStore {
    cache: Arc<ClientSessionMemoryCache>,
    configs: Mutex<HashMap<[u8; 32], ClientConfig>>,
}

#[rustler::resource_impl]
impl Resource for SessionStore {}

impl SessionStore {
    pub fn new(capacity: usize) -> Self {
        Self {
            cache: Arc::new(ClientSessionMemoryCache::new(capacity)),
            configs: Mutex::new(HashMap::new()),
        }
    }
}

impl<'a> rustler::Decoder<'a> for ByteBuf {
    fn decode(term: Term<'a>) -> rustler::NifResult<Self> {
        let bin: Binary<'a> = term.decode()?;
        Ok(Self(bin.as_slice().to_vec()))
    }
}

impl rustler::Encoder for ByteBuf {
    fn encode<'a>(&self, env: Env<'a>) -> Term<'a> {
        binary(env, &self.0)
    }
}

#[derive(NifUnitEnum, Clone, Copy, PartialEq)]
pub enum VerifyMode {
    Peer,
    None,
}

#[derive(NifUnitEnum, Clone, Copy, PartialEq)]
pub enum VerifyClient {
    None,
    Optional,
    Required,
}

#[derive(NifMap, Clone)]
pub struct CertInput {
    pub host: Option<String>,
    pub certfile: Option<String>,
    pub keyfile: Option<String>,
    pub cert: Option<ByteBuf>,
    pub key: Option<ByteBuf>,
}

pub struct CertBundle {
    default: Arc<CertifiedKey>,
    sni: HashMap<String, Arc<CertifiedKey>>,
}

#[derive(Debug)]
pub struct CertResolver {
    inner: RwLock<CertBundle>,
}

impl std::fmt::Debug for CertBundle {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CertBundle")
            .field("sni_count", &self.sni.len())
            .finish()
    }
}

impl CertResolver {
    pub fn new(bundle: CertBundle) -> Self {
        Self {
            inner: RwLock::new(bundle),
        }
    }

    pub fn reload(&self, bundle: CertBundle) {
        *self.inner.write().unwrap() = bundle;
    }
}

impl ResolvesServerCert for CertResolver {
    fn resolve(&self, client_hello: ClientHello<'_>) -> Option<Arc<CertifiedKey>> {
        let guard = self.inner.read().unwrap();
        if let Some(name) = client_hello.server_name() {
            let lower = name.to_ascii_lowercase();
            if let Some(cert) = guard.sni.get(&lower) {
                return Some(cert.clone());
            }
        }
        Some(guard.default.clone())
    }
}

#[derive(Debug)]
struct PinnedVerifier {
    hashes: Vec<[u8; 32]>,
    provider: Arc<CryptoProvider>,
}

impl ServerCertVerifier for PinnedVerifier {
    fn verify_server_cert(
        &self,
        end_entity: &CertificateDer<'_>,
        _intermediates: &[CertificateDer<'_>],
        _server_name: &ServerName<'_>,
        _ocsp_response: &[u8],
        _now: UnixTime,
    ) -> Result<ServerCertVerified, TlsError> {
        let sha256 = aws_lc_rs::cipher_suite::TLS13_AES_128_GCM_SHA256
            .tls13()
            .ok_or(TlsError::General("sha256 unavailable".into()))?
            .common
            .hash_provider;
        let digest = sha256.hash(end_entity.as_ref());
        if self
            .hashes
            .iter()
            .any(|pin| pin.as_slice() == digest.as_ref())
        {
            Ok(ServerCertVerified::assertion())
        } else {
            Err(TlsError::InvalidCertificate(
                CertificateError::UnknownIssuer,
            ))
        }
    }

    fn verify_tls12_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, TlsError> {
        verify_tls12_signature(
            message,
            cert,
            dss,
            &self.provider.signature_verification_algorithms,
        )
    }

    fn verify_tls13_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, TlsError> {
        verify_tls13_signature(
            message,
            cert,
            dss,
            &self.provider.signature_verification_algorithms,
        )
    }

    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        self.provider
            .signature_verification_algorithms
            .supported_schemes()
    }
}

#[derive(Debug)]
struct NoVerify {
    provider: Arc<CryptoProvider>,
}

impl ServerCertVerifier for NoVerify {
    fn verify_server_cert(
        &self,
        _end_entity: &CertificateDer<'_>,
        _intermediates: &[CertificateDer<'_>],
        _server_name: &ServerName<'_>,
        _ocsp_response: &[u8],
        _now: UnixTime,
    ) -> Result<ServerCertVerified, TlsError> {
        Ok(ServerCertVerified::assertion())
    }

    fn verify_tls12_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, TlsError> {
        verify_tls12_signature(
            message,
            cert,
            dss,
            &self.provider.signature_verification_algorithms,
        )
    }

    fn verify_tls13_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, TlsError> {
        verify_tls13_signature(
            message,
            cert,
            dss,
            &self.provider.signature_verification_algorithms,
        )
    }

    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        self.provider
            .signature_verification_algorithms
            .supported_schemes()
    }
}

pub fn provider() -> Arc<CryptoProvider> {
    Arc::new(aws_lc_rs::default_provider())
}

/// Reads a PEM file, or passes the in-memory alternative through.
fn pem_bytes<'a>(
    path: Option<&str>,
    pem: Option<&'a [u8]>,
    unreadable: fn() -> Atom,
) -> Result<Option<Cow<'a, [u8]>>, Failure> {
    match (pem, path) {
        (Some(bytes), _) => Ok(Some(Cow::Borrowed(bytes))),
        (None, Some(path)) => std::fs::read(path)
            .map(|bytes| Some(Cow::Owned(bytes)))
            .map_err(|_| Failure::Tls(unreadable())),
        (None, None) => Ok(None),
    }
}

fn parse_certs(pem: &[u8], invalid: fn() -> Atom) -> Result<Vec<CertificateDer<'static>>, Failure> {
    match CertificateDer::pem_slice_iter(pem).collect::<Result<Vec<_>, _>>() {
        Ok(certs) if !certs.is_empty() => Ok(certs),
        _ => Err(Failure::Tls(invalid())),
    }
}

fn parse_key(pem: &[u8]) -> Result<PrivateKeyDer<'static>, Failure> {
    PrivateKeyDer::from_pem_slice(pem).map_err(|_| Failure::Tls(key_invalid()))
}

/// Explains why a parsed certificate and key can't be used together.
fn pair_error(error: TlsError) -> Failure {
    Failure::Tls(match error {
        TlsError::InconsistentKeys(_) => key_mismatch(),
        TlsError::InvalidCertificate(_) => cert_invalid(),
        _ => key_invalid(),
    })
}

fn load_certified_key(
    certfile: Option<&str>,
    cert: Option<&[u8]>,
    keyfile: Option<&str>,
    key: Option<&[u8]>,
) -> Result<Arc<CertifiedKey>, Failure> {
    let cert = pem_bytes(certfile, cert, cert_unreadable)?.ok_or_else(invalid_options)?;
    let key = pem_bytes(keyfile, key, key_unreadable)?.ok_or_else(invalid_options)?;
    CertifiedKey::from_der(
        parse_certs(&cert, cert_invalid)?,
        parse_key(&key)?,
        &provider(),
    )
    .map(Arc::new)
    .map_err(pair_error)
}

pub fn load_bundle(
    certfile: Option<&str>,
    cert: Option<&[u8]>,
    keyfile: Option<&str>,
    key: Option<&[u8]>,
    sni_certs: &[CertInput],
) -> Result<CertBundle, Failure> {
    let default = load_certified_key(certfile, cert, keyfile, key)?;
    let mut sni = HashMap::with_capacity(sni_certs.len());
    for entry in sni_certs {
        let host = entry
            .host
            .as_deref()
            .ok_or_else(invalid_options)?
            .to_ascii_lowercase();
        let ck = load_certified_key(
            entry.certfile.as_deref(),
            entry.cert.as_ref().map(|b| b.0.as_slice()),
            entry.keyfile.as_deref(),
            entry.key.as_ref().map(|b| b.0.as_slice()),
        )?;
        sni.insert(host, ck);
    }
    Ok(CertBundle { default, sni })
}

fn parse_roots(pem: &[u8]) -> Result<Arc<RootCertStore>, Failure> {
    let mut roots = RootCertStore::empty();
    for cert in parse_certs(pem, ca_invalid)? {
        roots.add(cert).map_err(|_| Failure::Tls(ca_invalid()))?;
    }
    Ok(Arc::new(roots))
}

/// Trusted roots and a digest that changes with them.
#[derive(Clone)]
struct Roots {
    store: Arc<RootCertStore>,
    digest: [u8; 32],
}

impl Roots {
    fn new(store: RootCertStore) -> Result<Self, Atom> {
        let mut hash = Fingerprint::new()?;
        for root in &store.roots {
            hash.add(Some(&root.subject));
            hash.add(Some(&root.subject_public_key_info));
            hash.add(root.name_constraints.as_deref());
        }
        Ok(Self {
            store: Arc::new(store),
            digest: hash.finish()?,
        })
    }
}

/// Loading the system's roots takes milliseconds, so connections share them.
fn system_roots() -> Result<Roots, Failure> {
    static CACHE: Mutex<Option<(Instant, Roots)>> = Mutex::new(None);
    // Held while loading, so concurrent connects wait for one load.
    let mut cache = CACHE.lock().unwrap();
    if let Some((loaded_at, roots)) = cache.as_ref()
        && loaded_at.elapsed() < SYSTEM_ROOTS_TTL
    {
        return Ok(roots.clone());
    }
    let mut roots = RootCertStore::empty();
    roots.add_parsable_certificates(rustls_native_certs::load_native_certs().certs);
    if roots.is_empty() {
        return Err(Failure::Tls(no_trusted_roots()));
    }
    let roots = Roots::new(roots)?;
    *cache = Some((Instant::now(), roots.clone()));
    Ok(roots)
}

pub fn build_server_crypto(
    resolver: Arc<CertResolver>,
    verify_client: VerifyClient,
    cacertfile: Option<&str>,
    cacerts: Option<&[u8]>,
) -> Result<ServerConfig, Failure> {
    let provider = provider();
    let builder = ServerConfig::builder_with_provider(provider.clone())
        .with_protocol_versions(&[&rustls::version::TLS13])
        .map_err(|_| internal())?;
    let with_auth = if verify_client == VerifyClient::None {
        builder.with_no_client_auth()
    } else {
        let pem = pem_bytes(cacertfile, cacerts, ca_unreadable)?.ok_or_else(invalid_options)?;
        let mut verifier =
            WebPkiClientVerifier::builder_with_provider(parse_roots(&pem)?, provider);
        if verify_client == VerifyClient::Optional {
            verifier = verifier.allow_unauthenticated();
        }
        builder.with_client_cert_verifier(verifier.build().map_err(|_| Failure::Tls(ca_invalid()))?)
    };
    Ok(with_auth.with_cert_resolver(resolver))
}

/// A SHA-256 digest over separate fields.
struct Fingerprint(Box<dyn rustls::crypto::hash::Context>);

impl Fingerprint {
    fn new() -> Result<Self, Atom> {
        let sha256 = aws_lc_rs::cipher_suite::TLS13_AES_128_GCM_SHA256
            .tls13()
            .ok_or_else(internal)?
            .common
            .hash_provider;
        Ok(Self(sha256.start()))
    }

    fn add(&mut self, field: Option<&[u8]>) {
        // One more than the length, so that a missing field differs from an empty one.
        let len = field.map_or(0, |bytes| bytes.len() as u64 + 1);
        self.0.update(&len.to_be_bytes());
        self.0.update(field.unwrap_or_default());
    }

    fn finish(self) -> Result<[u8; 32], Atom> {
        let digest = self.0.finish();
        digest.as_ref().try_into().map_err(|_| internal())
    }
}

fn client_config_fingerprint(
    verify: VerifyMode,
    cert_hashes: &[ByteBuf],
    cacerts: Option<&[u8]>,
    system_roots: Option<&Roots>,
    cert: Option<&[u8]>,
    key: Option<&[u8]>,
) -> Result<[u8; 32], Atom> {
    let mut hash = Fingerprint::new()?;
    hash.add(Some(&[match verify {
        VerifyMode::Peer => 1,
        VerifyMode::None => 2,
    }]));
    hash.add(cacerts);
    hash.add(system_roots.map(|roots| roots.digest.as_slice()));
    hash.add(cert);
    hash.add(key);
    for pin in cert_hashes {
        hash.add(Some(&pin.0));
    }
    hash.finish()
}

#[allow(clippy::too_many_arguments)]
pub fn build_client_crypto(
    verify: VerifyMode,
    cert_hashes: &[ByteBuf],
    cacertfile: Option<&str>,
    cacerts: Option<&[u8]>,
    certfile: Option<&str>,
    cert: Option<&[u8]>,
    keyfile: Option<&str>,
    key: Option<&[u8]>,
    session_store: Option<&ResourceArc<SessionStore>>,
    early_data: bool,
) -> Result<ClientConfig, Failure> {
    // Fingerprint contents, not paths, so rotated files take effect.
    let cacerts = pem_bytes(cacertfile, cacerts, ca_unreadable)?;
    let cert = pem_bytes(certfile, cert, cert_unreadable)?;
    let key = pem_bytes(keyfile, key, key_unreadable)?;
    let (cacerts, cert, key) = (cacerts.as_deref(), cert.as_deref(), key.as_deref());
    let system_roots = (cert_hashes.is_empty() && verify == VerifyMode::Peer && cacerts.is_none())
        .then(system_roots)
        .transpose()?;

    let fingerprint = if let Some(store) = session_store {
        let fp = client_config_fingerprint(
            verify,
            cert_hashes,
            cacerts,
            system_roots.as_ref(),
            cert,
            key,
        )?;
        if let Some(cached) = store.configs.lock().unwrap().get(&fp) {
            let mut cfg = cached.clone();
            cfg.enable_early_data = early_data;
            return Ok(cfg);
        }
        Some(fp)
    } else {
        None
    };

    let provider = provider();
    let builder = ClientConfig::builder_with_provider(provider.clone())
        .with_protocol_versions(&[&rustls::version::TLS13])
        .map_err(|_| internal())?;

    let client_auth = match (cert, key) {
        (Some(cert), Some(key)) => Some((parse_certs(cert, cert_invalid)?, parse_key(key)?)),
        _ => None,
    };

    let finish =
        |verifier_builder: rustls::ConfigBuilder<ClientConfig, rustls::client::WantsClientCert>| {
            let mut cfg = if let Some((certs, key)) = client_auth {
                verifier_builder
                    .with_client_auth_cert(certs, key)
                    .map_err(pair_error)?
            } else {
                verifier_builder.with_no_client_auth()
            };
            if let Some(store) = session_store {
                cfg.resumption = Resumption::store(store.cache.clone());
                if let Some(fp) = fingerprint {
                    let mut guard = store.configs.lock().unwrap();
                    if guard.len() >= MAX_CACHED_CONFIGS {
                        guard.clear();
                    }
                    guard.insert(fp, cfg.clone());
                }
            }
            if early_data {
                cfg.enable_early_data = true;
            }
            Ok(cfg)
        };

    if !cert_hashes.is_empty() {
        let mut pins = Vec::with_capacity(cert_hashes.len());
        for raw in cert_hashes {
            let pin: [u8; 32] = raw.0.as_slice().try_into().map_err(|_| invalid_options())?;
            pins.push(pin);
        }
        let verifier = Arc::new(PinnedVerifier {
            hashes: pins,
            provider,
        });
        return finish(
            builder
                .dangerous()
                .with_custom_certificate_verifier(verifier),
        );
    }

    match verify {
        VerifyMode::None => {
            let verifier = Arc::new(NoVerify { provider });
            finish(
                builder
                    .dangerous()
                    .with_custom_certificate_verifier(verifier),
            )
        }
        VerifyMode::Peer => {
            let roots = match (cacerts, system_roots) {
                (Some(pem), _) => parse_roots(pem)?,
                (None, Some(roots)) => roots.store,
                (None, None) => return Err(internal().into()),
            };
            finish(builder.with_root_certificates(roots))
        }
    }
}

pub fn peer_certs(c: &Connection) -> Vec<Vec<u8>> {
    c.peer_identity()
        .and_then(|id| id.downcast::<Vec<CertificateDer<'static>>>().ok())
        .map(|certs| certs.into_iter().map(|c| c.as_ref().to_vec()).collect())
        .unwrap_or_default()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn configurations_are_kept_apart_by_what_they_trust() {
        let roots = |names: &[&str]| {
            let anchors = names.iter().map(|name| rustls::pki_types::TrustAnchor {
                subject: name.as_bytes().to_vec().into(),
                subject_public_key_info: b"key".as_slice().into(),
                name_constraints: None,
            });
            Roots::new(RootCertStore::from_iter(anchors)).unwrap()
        };
        let fingerprint = |pins: &[ByteBuf], cacerts: Option<&[u8]>, roots: Option<Roots>| {
            let peer = VerifyMode::Peer;
            client_config_fingerprint(peer, pins, cacerts, roots.as_ref(), None, None).unwrap()
        };
        let both = fingerprint(&[], None, Some(roots(&["a", "b"])));
        assert_eq!(both, fingerprint(&[], None, Some(roots(&["a", "b"]))));
        let others = [
            fingerprint(&[], None, Some(roots(&["a"]))),
            fingerprint(&[], None, None),
            fingerprint(&[], Some(b""), None),
            fingerprint(&[ByteBuf(vec![1; 32])], None, None),
        ];
        for (index, other) in others.iter().enumerate() {
            assert_ne!(&both, other);
            assert!(!others[index + 1..].contains(other));
        }
    }
}
