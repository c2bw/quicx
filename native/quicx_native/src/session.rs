//! Wraps the TLS sessions of connections, to see packets that Quinn doesn't report.
use crate::frames;
use crate::padding::LoneAcks;
use crate::stops::Stops;
use quinn::crypto::{
    self, CryptoError, ExportKeyingMaterialError, HeaderKey, KeyPair, Keys, PacketKey, Session,
    UnsupportedVersion,
};
use quinn::{ConnectError, Connection, ConnectionId, Side};
use quinn_proto::TransportError;
use quinn_proto::transport_parameters::TransportParameters;
use std::any::Any;
use std::sync::Arc;

/// What Quinn returns as the handshake data of a connection.
struct Handshake {
    data: Option<Box<dyn Any>>,
    stops: Arc<Stops>,
}

fn handshake(conn: &Connection) -> Option<Box<Handshake>> {
    conn.handshake_data()?.downcast().ok()
}

pub fn protocol(conn: &Connection) -> Option<Vec<u8>> {
    let data = handshake(conn)?.data?;
    data.downcast::<crypto::rustls::HandshakeData>()
        .ok()?
        .protocol
}

pub fn stops(conn: &Connection) -> Option<Arc<Stops>> {
    Some(handshake(conn)?.stops)
}

struct WatchedKey {
    inner: Box<dyn PacketKey>,
    lone_acks: Option<Arc<LoneAcks>>,
    stops: Arc<Stops>,
}

impl PacketKey for WatchedKey {
    fn encrypt(&self, packet: u64, buf: &mut [u8], header_len: usize) {
        if let Some(lone_acks) = &self.lone_acks {
            // Handshake packets have a long header, and their own numbers.
            let short_header = buf[0] & 0x80 == 0;
            if short_header && frames::only_ack(&buf[header_len..buf.len() - self.tag_len()]) {
                lone_acks.sent(packet, buf.len());
            }
        }
        self.inner.encrypt(packet, buf, header_len);
    }

    fn decrypt(
        &self,
        packet: u64,
        header: &[u8],
        payload: &mut bytes::BytesMut,
    ) -> Result<(), CryptoError> {
        self.inner.decrypt(packet, header, payload)?;
        self.stops.received(payload);
        Ok(())
    }

    fn tag_len(&self) -> usize {
        self.inner.tag_len()
    }

    fn confidentiality_limit(&self) -> u64 {
        self.inner.confidentiality_limit()
    }

    fn integrity_limit(&self) -> u64 {
        self.inner.integrity_limit()
    }
}

struct WatchedSession {
    inner: Box<dyn Session>,
    lone_acks: Option<Arc<LoneAcks>>,
    stops: Arc<Stops>,
}

impl WatchedSession {
    fn watch(&self, keys: KeyPair<Box<dyn PacketKey>>) -> KeyPair<Box<dyn PacketKey>> {
        let watch = |inner| {
            Box::new(WatchedKey {
                inner,
                lone_acks: self.lone_acks.clone(),
                stops: self.stops.clone(),
            })
        };
        KeyPair {
            local: watch(keys.local),
            remote: watch(keys.remote),
        }
    }
}

impl Session for WatchedSession {
    fn write_handshake(&mut self, buf: &mut Vec<u8>) -> Option<Keys> {
        let keys = self.inner.write_handshake(buf)?;
        Some(Keys {
            header: keys.header,
            packet: self.watch(keys.packet),
        })
    }

    fn next_1rtt_keys(&mut self) -> Option<KeyPair<Box<dyn PacketKey>>> {
        let keys = self.inner.next_1rtt_keys()?;
        Some(self.watch(keys))
    }

    fn initial_keys(&self, dst_cid: &ConnectionId, side: Side) -> Keys {
        self.inner.initial_keys(dst_cid, side)
    }

    fn handshake_data(&self) -> Option<Box<dyn Any>> {
        Some(Box::new(Handshake {
            data: self.inner.handshake_data(),
            stops: self.stops.clone(),
        }))
    }

    fn peer_identity(&self) -> Option<Box<dyn Any>> {
        self.inner.peer_identity()
    }

    fn early_crypto(&self) -> Option<(Box<dyn HeaderKey>, Box<dyn PacketKey>)> {
        let (header, inner) = self.inner.early_crypto()?;
        let packet = Box::new(WatchedKey {
            inner,
            lone_acks: None,
            stops: self.stops.clone(),
        });
        Some((header, packet))
    }

    fn early_data_accepted(&self) -> Option<bool> {
        self.inner.early_data_accepted()
    }

    fn is_handshaking(&self) -> bool {
        self.inner.is_handshaking()
    }

    fn read_handshake(&mut self, buf: &[u8]) -> Result<bool, TransportError> {
        self.inner.read_handshake(buf)
    }

    fn transport_parameters(&self) -> Result<Option<TransportParameters>, TransportError> {
        self.inner.transport_parameters()
    }

    fn is_valid_retry(&self, orig_dst_cid: &ConnectionId, header: &[u8], payload: &[u8]) -> bool {
        self.inner.is_valid_retry(orig_dst_cid, header, payload)
    }

    fn export_keying_material(
        &self,
        output: &mut [u8],
        label: &[u8],
        context: &[u8],
    ) -> Result<(), ExportKeyingMaterialError> {
        self.inner.export_keying_material(output, label, context)
    }
}

/// A TLS configuration whose sessions are watched. With `lone_acks`, it is for a
/// single connection.
pub struct Watched<T: ?Sized> {
    pub inner: Arc<T>,
    pub lone_acks: Option<Arc<LoneAcks>>,
}

impl crypto::ClientConfig for Watched<dyn crypto::ClientConfig> {
    fn start_session(
        self: Arc<Self>,
        version: u32,
        server_name: &str,
        params: &TransportParameters,
    ) -> Result<Box<dyn Session>, ConnectError> {
        let session = self
            .inner
            .clone()
            .start_session(version, server_name, params)?;
        Ok(Box::new(WatchedSession {
            inner: session,
            lone_acks: self.lone_acks.clone(),
            stops: Arc::default(),
        }))
    }
}

impl crypto::ServerConfig for Watched<dyn crypto::ServerConfig> {
    fn initial_keys(
        &self,
        version: u32,
        dst_cid: &ConnectionId,
    ) -> Result<Keys, UnsupportedVersion> {
        self.inner.initial_keys(version, dst_cid)
    }

    fn retry_tag(&self, version: u32, orig_dst_cid: &ConnectionId, packet: &[u8]) -> [u8; 16] {
        self.inner.retry_tag(version, orig_dst_cid, packet)
    }

    fn start_session(
        self: Arc<Self>,
        version: u32,
        params: &TransportParameters,
    ) -> Box<dyn Session> {
        Box::new(WatchedSession {
            inner: self.inner.clone().start_session(version, params),
            lone_acks: self.lone_acks.clone(),
            stops: Arc::default(),
        })
    }
}
