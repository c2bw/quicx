//! Lets CONNECTION_CLOSE through a full congestion window.
//!
//! quinn-proto 0.11 applies congestion control and pacing to its close packet
//! while unsent stream data is queued. Later acknowledgements are ignored, so
//! the window never reopens and the peer has to wait for its idle timeout. Once
//! a connection is closing, all it can send is that packet, so this wrapper
//! reports an open window from then on. It can go once a Quinn release exempts
//! close packets itself.
use crate::padding::LoneAcks;
use quinn::Connection;
use quinn::congestion::{Controller, ControllerFactory, ControllerMetrics};
use quinn_proto::RttEstimator;
use std::any::Any;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Instant;

/// Quinn also skips pacing above `u32::MAX`.
const OPEN_WINDOW: u64 = 1 << 33;

#[derive(Clone, Default)]
pub struct Closing(Arc<AtomicBool>);

impl Closing {
    pub fn start(&self) {
        self.0.store(true, Ordering::Release);
    }

    fn started(&self) -> bool {
        self.0.load(Ordering::Acquire)
    }
}

/// Call this right before closing a connection.
pub fn prepare(conn: &Connection) {
    if let Ok(controller) = conn.congestion_state().into_any().downcast::<Exempt>() {
        controller.connection.start();
    }
}

pub struct ExemptFactory {
    pub inner: Arc<dyn ControllerFactory + Send + Sync>,
    /// Set when the whole endpoint closes.
    pub endpoint: Closing,
    pub lone_acks: Arc<LoneAcks>,
}

impl ControllerFactory for ExemptFactory {
    fn build(self: Arc<Self>, now: Instant, mtu: u16) -> Box<dyn Controller> {
        Box::new(Exempt {
            inner: self.inner.clone().build(now, mtu),
            connection: Closing::default(),
            endpoint: self.endpoint.clone(),
            lone_acks: self.lone_acks.clone(),
        })
    }
}

struct Exempt {
    inner: Box<dyn Controller>,
    connection: Closing,
    endpoint: Closing,
    lone_acks: Arc<LoneAcks>,
}

impl Controller for Exempt {
    fn on_sent(&mut self, now: Instant, bytes: u64, last_packet: u64) {
        self.inner.on_sent(now, bytes, last_packet);
    }

    fn on_ack(
        &mut self,
        now: Instant,
        sent: Instant,
        bytes: u64,
        app_limited: bool,
        rtt: &RttEstimator,
    ) {
        self.inner.on_ack(now, sent, bytes, app_limited, rtt);
    }

    fn on_end_acks(
        &mut self,
        now: Instant,
        in_flight: u64,
        app_limited: bool,
        largest_acked: Option<u64>,
    ) {
        if let Some(largest) = largest_acked {
            self.lone_acks.acknowledged(largest);
        }
        self.inner
            .on_end_acks(now, in_flight, app_limited, largest_acked);
    }

    fn on_congestion_event(&mut self, now: Instant, sent: Instant, persistent: bool, lost: u64) {
        self.inner.on_congestion_event(now, sent, persistent, lost);
    }

    fn on_mtu_update(&mut self, mtu: u16) {
        self.inner.on_mtu_update(mtu);
    }

    fn window(&self) -> u64 {
        if self.connection.started() || self.endpoint.started() {
            OPEN_WINDOW
        } else {
            self.inner.window() + self.lone_acks.bytes()
        }
    }

    fn metrics(&self) -> ControllerMetrics {
        self.inner.metrics()
    }

    fn clone_box(&self) -> Box<dyn Controller> {
        Box::new(Self {
            inner: self.inner.clone_box(),
            connection: self.connection.clone(),
            endpoint: self.endpoint.clone(),
            lone_acks: self.lone_acks.clone(),
        })
    }

    fn initial_window(&self) -> u64 {
        self.inner.initial_window()
    }

    fn into_any(self: Box<Self>) -> Box<dyn Any> {
        self
    }
}
