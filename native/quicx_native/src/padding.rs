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
use std::collections::VecDeque;
use std::sync::Mutex;
use std::sync::atomic::{AtomicU64, Ordering};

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

    pub fn sent(&self, number: u64, size: usize) {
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

#[cfg(test)]
mod tests {
    use super::*;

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
