use super::*;
#[derive(NifMap)]
pub struct Stats {
    rtt_us: u64,
    min_rtt_us: u64,
    cwnd_bytes: u64,
    current_mtu: u16,
    congestion_events: u64,
    sent_packets: u64,
    udp_tx_bytes: u64,
    udp_rx_bytes: u64,
    lost_packets: u64,
    lost_bytes: u64,
    datagrams_sent: u64,
    datagrams_received: u64,
    datagram_queue_full: u64,
    pending_operations: usize,
}
/// Totals since the listener started, except for `pending`.
#[derive(NifMap)]
pub struct ListenerStats {
    pub completed: u64,
    pub failed: u64,
    pub timed_out: u64,
    pub refused: u64,
    pub retried: u64,
    pub pending: usize,
}
pub fn snapshot(h: &Handle, snap: runtime::Snapshot) -> Outcome {
    if let Kind::Listener(_, _, backlog) = h.kind.as_ref() {
        return Ok(Value::ListenerStats(backlog.stats()));
    }
    let s = h.conn()?.stats();
    Ok(Value::Stats(Stats {
        rtt_us: s.path.rtt.as_micros() as u64,
        min_rtt_us: s.path.min_rtt.as_micros() as u64,
        cwnd_bytes: s.path.cwnd,
        current_mtu: s.path.current_mtu,
        congestion_events: s.path.congestion_events,
        sent_packets: s.path.sent_packets,
        udp_tx_bytes: s.udp_tx.bytes,
        udp_rx_bytes: s.udp_rx.bytes,
        lost_packets: s.path.lost_packets,
        lost_bytes: s.path.lost_bytes,
        datagrams_sent: s.frame_tx.datagram,
        datagrams_received: s.frame_rx.datagram,
        datagram_queue_full: h.full.load(std::sync::atomic::Ordering::Relaxed),
        pending_operations: snap.pending_operations,
    }))
}
