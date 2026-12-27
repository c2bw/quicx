//! Keeps padded ACKs from filling the congestion window.
//!
//! With `pad_to_mtu`, quinn-proto 0.11 also pads packets that only carry ACKs.
//! Padding makes them count as in flight, but a peer with nothing to send does
//! not acknowledge them. About ten fill the initial window, and the connection
//! can never send again. Unpadded ACKs do not count, so this leaves the padded
//! ones out as well: packet keys see each packet before encryption and note the
//! ones that only carry ACKs, and the congestion controller adds their size to
//! its window until later packets are acknowledged. It can go once a Quinn
//! release no longer blocks on them.
use quinn::crypto::{
    self, CryptoError, ExportKeyingMaterialError, HeaderKey, KeyPair, Keys, PacketKey, Session,
    UnsupportedVersion,
};
use quinn::{ConnectError, ConnectionId, Side};
use quinn_proto::TransportError;
use quinn_proto::transport_parameters::TransportParameters;
use std::any::Any;
use std::collections::VecDeque;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

/// Quinn stops counting the oldest ones above this number.
const MAX_LONE_ACKS: usize = 1_001;

/// Packets of one connection that only carry ACKs and may still be in flight.
#[derive(Default)]
pub struct LoneAcks {
    packets: Mutex<VecDeque<(u64, u64)>>,
    bytes: AtomicU64,
}

impl LoneAcks {
    pub fn bytes(&self) -> u64 {
        self.bytes.load(Ordering::Relaxed)
    }

    /// Everything up to `largest` has been acknowledged, or will be found lost.
    pub fn acknowledged(&self, largest: u64) {
        let mut packets = self.packets.lock().unwrap();
        while packets
            .front()
            .is_some_and(|&(number, _)| number <= largest)
        {
            self.forget_oldest(&mut packets);
        }
    }

    fn sent(&self, number: u64, size: usize) {
        let mut packets = self.packets.lock().unwrap();
        if packets.len() == MAX_LONE_ACKS {
            self.forget_oldest(&mut packets);
        }
        packets.push_back((number, size as u64));
        self.bytes.fetch_add(size as u64, Ordering::Relaxed);
    }

    fn forget_oldest(&self, packets: &mut VecDeque<(u64, u64)>) {
        if let Some((_, size)) = packets.pop_front() {
            self.bytes.fetch_sub(size, Ordering::Relaxed);
        }
    }
}

/// Whether these frames are one ACK followed by padding.
fn only_ack(frames: &[u8]) -> bool {
    fn varint(bytes: &mut &[u8]) -> Option<u64> {
        let len = 1 << (bytes.first()? >> 6);
        let (value, rest) = bytes.split_at_checked(len)?;
        *bytes = rest;
        let first = u64::from(value[0] & 0x3f);
        Some(value[1..].iter().fold(first, |n, b| n << 8 | u64::from(*b)))
    }

    fn skip_ack(bytes: &mut &[u8]) -> Option<()> {
        let kind = varint(bytes)?;
        if kind != 0x02 && kind != 0x03 {
            return None;
        }
        // Largest acknowledged and delay, then the ranges after the first one.
        varint(bytes)?;
        varint(bytes)?;
        let ranges = varint(bytes)?;
        varint(bytes)?;
        for _ in 0..ranges {
            varint(bytes)?;
            varint(bytes)?;
        }
        if kind == 0x03 {
            for _ in 0..3 {
                varint(bytes)?;
            }
        }
        Some(())
    }

    let mut rest = frames;
    skip_ack(&mut rest).is_some() && rest.iter().all(|byte| *byte == 0)
}

/// Encrypts 1-RTT packets.
struct TrackedKey {
    inner: Box<dyn PacketKey>,
    lone_acks: Arc<LoneAcks>,
}

impl PacketKey for TrackedKey {
    fn encrypt(&self, packet: u64, buf: &mut [u8], header_len: usize) {
        // Handshake packets have a long header, and their own numbers.
        let short_header = buf[0] & 0x80 == 0;
        if short_header && only_ack(&buf[header_len..buf.len() - self.tag_len()]) {
            self.lone_acks.sent(packet, buf.len());
        }
        self.inner.encrypt(packet, buf, header_len);
    }

    fn decrypt(
        &self,
        packet: u64,
        header: &[u8],
        payload: &mut bytes::BytesMut,
    ) -> Result<(), CryptoError> {
        self.inner.decrypt(packet, header, payload)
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

struct TrackedSession {
    inner: Box<dyn Session>,
    lone_acks: Arc<LoneAcks>,
}

impl TrackedSession {
    fn track(&self, keys: KeyPair<Box<dyn PacketKey>>) -> KeyPair<Box<dyn PacketKey>> {
        KeyPair {
            local: Box::new(TrackedKey {
                inner: keys.local,
                lone_acks: self.lone_acks.clone(),
            }),
            remote: keys.remote,
        }
    }
}

impl Session for TrackedSession {
    fn write_handshake(&mut self, buf: &mut Vec<u8>) -> Option<Keys> {
        let keys = self.inner.write_handshake(buf)?;
        Some(Keys {
            header: keys.header,
            packet: self.track(keys.packet),
        })
    }

    fn next_1rtt_keys(&mut self) -> Option<KeyPair<Box<dyn PacketKey>>> {
        let keys = self.inner.next_1rtt_keys()?;
        Some(self.track(keys))
    }

    fn initial_keys(&self, dst_cid: &ConnectionId, side: Side) -> Keys {
        self.inner.initial_keys(dst_cid, side)
    }

    fn handshake_data(&self) -> Option<Box<dyn Any>> {
        self.inner.handshake_data()
    }

    fn peer_identity(&self) -> Option<Box<dyn Any>> {
        self.inner.peer_identity()
    }

    fn early_crypto(&self) -> Option<(Box<dyn HeaderKey>, Box<dyn PacketKey>)> {
        self.inner.early_crypto()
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

/// The TLS configuration for one connection.
pub struct Tracked<T: ?Sized> {
    pub inner: Arc<T>,
    pub lone_acks: Arc<LoneAcks>,
}

impl crypto::ClientConfig for Tracked<dyn crypto::ClientConfig> {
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
        Ok(Box::new(TrackedSession {
            inner: session,
            lone_acks: self.lone_acks.clone(),
        }))
    }
}

impl crypto::ServerConfig for Tracked<dyn crypto::ServerConfig> {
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
        Box::new(TrackedSession {
            inner: self.inner.clone().start_session(version, params),
            lone_acks: self.lone_acks.clone(),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn recognizes_packets_with_only_an_ack() {
        // Largest 5, delay 1, no more ranges, first range 5.
        let ack = [0x02, 5, 1, 0, 5];
        assert!(only_ack(&ack));
        assert!(only_ack(&[&ack[..], &[0; 100]].concat()));
        // A two-byte number, one more range, and ECN counts.
        assert!(only_ack(&[0x03, 0x41, 0x00, 1, 1, 5, 2, 3, 9, 0, 1, 0, 0]));

        // Followed by a PING, or by stream data.
        assert!(!only_ack(&[&ack[..], &[0x01, 0, 0]].concat()));
        assert!(!only_ack(&[&ack[..], &[0x0b, 0, 1, b'x']].concat()));
        // No ACK, or cut short.
        assert!(!only_ack(&[]));
        assert!(!only_ack(&[0; 20]));
        assert!(!only_ack(&[0x01, 0, 0]));
        assert!(!only_ack(&[0x02, 5, 1, 9, 5, 1]));
    }

    #[test]
    fn counts_bytes_until_later_packets_are_acknowledged() {
        let acks = LoneAcks::default();
        acks.sent(3, 1200);
        acks.sent(7, 1200);
        assert_eq!(acks.bytes(), 2400);
        acks.acknowledged(5);
        assert_eq!(acks.bytes(), 1200);
        acks.acknowledged(7);
        assert_eq!(acks.bytes(), 0);

        for number in 0..3_000 {
            acks.sent(number, 1);
        }
        assert_eq!(acks.bytes(), MAX_LONE_ACKS as u64);
    }
}
