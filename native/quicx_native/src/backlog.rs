//! Per-listener handshake driver.
//!
//! Handshakes run concurrently and independently of `accept` calls, so a peer
//! that stalls cannot occupy an acceptor and an expiring `accept` deadline
//! cannot abort a handshake. Every attempt holds one of `max` slots from its
//! first packet until the connection is handed to an acceptor.
use super::*;
use config::PerPeer;
use endpoint::{handshake, protocol, track_handshake};
use quinn::{Connecting, ServerConfig};
use std::collections::VecDeque;
use std::sync::atomic::{AtomicU64, Ordering};
use tokio::sync::{Notify, OwnedSemaphorePermit};
use tokio_util::sync::DropGuard;

const STOP_GRACE: Duration = Duration::from_secs(1);

#[derive(NifUnitEnum, Clone, Copy, PartialEq)]
pub enum RetryMode {
    Auto,
    Always,
    Never,
}

#[derive(Clone, Copy)]
pub struct Limits {
    pub max: usize,
    pub timeout: Duration,
    pub retry: RetryMode,
    /// Hand out connections before the handshake completes (0-RTT acceptors).
    pub early: bool,
    /// Read TLS early data even if connections are only handed out afterwards.
    pub early_data: bool,
}

pub struct Accepted {
    pub conn: Connection,
    pub watch: Option<HandshakeWatch>,
}

enum Item {
    Ready(Accepted),
    Early(Accepted),
    Failed(Failure),
}

#[derive(Default)]
struct Queue {
    items: VecDeque<(Item, OwnedSemaphorePermit)>,
    /// Set once nothing can be accepted any more, to what peers are told.
    closed: Option<(VarInt, Vec<u8>)>,
}

/// Closes a connection that nobody will accept.
fn dismiss(item: Item, (code, reason): &(VarInt, Vec<u8>)) {
    if let Item::Ready(accepted) | Item::Early(accepted) = item {
        closing::prepare(&accepted.conn);
        accepted.conn.close(*code, reason);
    }
}

#[derive(Default)]
struct Counters {
    completed: AtomicU64,
    failed: AtomicU64,
    timed_out: AtomicU64,
    refused: AtomicU64,
    retried: AtomicU64,
}

fn count(counter: &AtomicU64) {
    counter.fetch_add(1, Ordering::Relaxed);
}

struct Shared {
    queue: Mutex<Queue>,
    changed: Notify,
    slots: Arc<Semaphore>,
    counters: Counters,
}

impl Shared {
    /// `None` stands for a peer that stalled.
    fn record(&self, outcome: Option<&Result<(), Failure>>) {
        count(match outcome {
            Some(Ok(())) => &self.counters.completed,
            Some(Err(_)) => &self.counters.failed,
            None => &self.counters.timed_out,
        });
    }

    fn push(&self, item: Item, slot: OwnedSemaphorePermit) {
        let mut queue = self.queue.lock().unwrap();
        if let Some(notice) = &queue.closed {
            return dismiss(item, notice);
        }
        queue.items.push_back((item, slot));
        drop(queue);
        self.changed.notify_waiters();
    }

    /// Resolves an early connection that no 0-RTT acceptor has taken yet.
    /// `None` discards it: the peer stalled.
    fn settle(&self, id: usize, outcome: Option<Result<(), Failure>>) {
        let mut queue = self.queue.lock().unwrap();
        let Some(index) = queue.items.iter().position(
            |(item, _)| matches!(item, Item::Early(accepted) if accepted.conn.stable_id() == id),
        ) else {
            return;
        };
        let Some((Item::Early(accepted), slot)) = queue.items.remove(index) else {
            return;
        };
        drop(queue);
        match outcome {
            Some(Ok(())) => self.push(Item::Ready(accepted), slot),
            Some(Err(failure)) => self.push(Item::Failed(failure), slot),
            None => (),
        }
    }

    fn take(&self, early: bool) -> Option<Result<Accepted, Failure>> {
        let mut queue = self.queue.lock().unwrap();
        let index = queue
            .items
            .iter()
            .position(|(item, _)| early || !matches!(item, Item::Early(_)));
        match index.and_then(|index| queue.items.remove(index)) {
            Some((Item::Ready(accepted) | Item::Early(accepted), _slot)) => Some(Ok(accepted)),
            Some((Item::Failed(failure), _slot)) => Some(Err(failure)),
            None if queue.closed.is_some() => Some(Err(closed().into())),
            None => None,
        }
    }

    /// Frees slots held by results nobody can use any more.
    fn purge(&self) {
        self.queue
            .lock()
            .unwrap()
            .items
            .retain(|(item, _)| match item {
                Item::Ready(accepted) | Item::Early(accepted) => {
                    accepted.conn.close_reason().is_none()
                }
                Item::Failed(_) => false,
            });
    }

    fn close(&self, code: u64, reason: &[u8]) {
        let notice = (VarInt::from_u64(code).unwrap_or_default(), reason.to_vec());
        let items = {
            let mut queue = self.queue.lock().unwrap();
            // The first notice stands.
            if queue.closed.is_some() {
                return;
            }
            queue.closed = Some(notice.clone());
            std::mem::take(&mut queue.items)
        };
        for (item, _) in items {
            dismiss(item, &notice);
        }
        self.changed.notify_waiters();
    }
}

/// Dropping the backlog stops its driver, which owns a clone of the endpoint.
pub struct Backlog {
    shared: Arc<Shared>,
    max: usize,
    pub draining: Token,
    _stop: DropGuard,
}

impl Backlog {
    pub fn start(
        endpoint: Endpoint,
        limits: Limits,
        per_peer: PerPeer<ServerConfig>,
        root: &Token,
    ) -> Self {
        let shared = Arc::new(Shared {
            queue: Mutex::default(),
            changed: Notify::new(),
            slots: Arc::new(Semaphore::new(limits.max)),
            counters: Counters::default(),
        });
        let stop = root.child_token();
        let draining = Token::new();
        tokio::spawn(drive(
            endpoint,
            limits,
            per_peer,
            shared.clone(),
            stop.clone(),
            draining.clone(),
        ));
        Self {
            shared,
            max: limits.max,
            draining,
            _stop: stop.drop_guard(),
        }
    }

    /// Turns away new clients and closes connections nobody has accepted yet.
    /// Handshakes in progress get the same notice when they complete.
    pub fn stop_accepting(&self, code: u64, reason: &[u8]) {
        self.shared.close(code, reason);
        self.draining.cancel();
    }

    pub fn stats(&self) -> stats::ListenerStats {
        let counters = &self.shared.counters;
        let get = |counter: &AtomicU64| counter.load(Ordering::Relaxed);
        stats::ListenerStats {
            completed: get(&counters.completed),
            failed: get(&counters.failed),
            timed_out: get(&counters.timed_out),
            refused: get(&counters.refused),
            retried: get(&counters.retried),
            pending: self
                .max
                .saturating_sub(self.shared.slots.available_permits()),
        }
    }

    pub async fn accept(&self, early: bool) -> Result<Accepted, Failure> {
        loop {
            let changed = self.shared.changed.notified();
            tokio::pin!(changed);
            // Register before checking, so a concurrent push isn't missed.
            changed.as_mut().enable();
            if let Some(result) = self.shared.take(early) {
                return result;
            }
            changed.await;
        }
    }
}

async fn drive(
    endpoint: Endpoint,
    limits: Limits,
    per_peer: PerPeer<ServerConfig>,
    shared: Arc<Shared>,
    stop: Token,
    draining: Token,
) {
    let slots = shared.slots.clone();
    loop {
        let incoming = tokio::select! {
            biased;
            _ = stop.cancelled() => break,
            incoming = endpoint.accept() => incoming
        };
        let Some(incoming) = incoming else { break };
        if draining.is_cancelled() {
            incoming.refuse();
            count(&shared.counters.refused);
            continue;
        }
        let retry = match limits.retry {
            RetryMode::Always => true,
            RetryMode::Never => false,
            RetryMode::Auto => slots.available_permits() <= limits.max / 2,
        };
        if retry && !incoming.remote_address_validated() {
            // Unvalidated attempts can always be retried.
            let _ = incoming.retry();
            count(&shared.counters.retried);
            continue;
        }
        if slots.available_permits() == 0 {
            shared.purge();
        }
        let Ok(slot) = slots.clone().try_acquire_owned() else {
            incoming.refuse();
            count(&shared.counters.refused);
            continue;
        };
        let accepted = match per_peer.config(incoming.remote_address()) {
            Some(config) => incoming.accept_with(config),
            None => incoming.accept(),
        };
        let connecting = match accepted {
            Ok(connecting) => connecting,
            Err(error) => {
                count(&shared.counters.failed);
                shared.push(Item::Failed(handshake(error)), slot);
                continue;
            }
        };
        let (shared, stop) = (shared.clone(), stop.clone());
        tokio::spawn(async move {
            // Quinn closes a dropped connection with code 0. After a stop, leave
            // time for the endpoint's own close to arrive first.
            let stopped = async {
                stop.cancelled().await;
                tokio::time::sleep(STOP_GRACE).await;
            };
            tokio::select! {
                biased;
                _ = establish(connecting, slot, limits, &shared) => (),
                _ = stopped => ()
            }
        });
    }
    shared.close(0, b"");
}

async fn establish(
    connecting: Connecting,
    slot: OwnedSemaphorePermit,
    limits: Limits,
    shared: &Shared,
) {
    let deadline = tokio::time::Instant::now() + limits.timeout;
    if !limits.early_data {
        // A stalled peer is dropped without waking an acceptor.
        let Ok(result) = tokio::time::timeout_at(deadline, connecting).await else {
            return shared.record(None);
        };
        let item = match result
            .map_err(handshake)
            .and_then(|conn| protocol(&conn).map(|_| conn))
        {
            Ok(conn) => {
                count(&shared.counters.completed);
                Item::Ready(Accepted { conn, watch: None })
            }
            Err(failure) => {
                count(&shared.counters.failed);
                Item::Failed(failure)
            }
        };
        return shared.push(item, slot);
    }

    // Quinn always grants incoming connections 0.5-RTT access.
    let Ok((conn, accepted)) = connecting.into_0rtt() else {
        return;
    };
    let mut watch = track_handshake(accepted);
    let connection = Accepted {
        conn: conn.clone(),
        watch: Some(watch.clone()),
    };
    let mut slot = Some(slot);
    let mut held = Some(connection);
    if limits.early
        && let (Some(connection), Some(slot)) = (held.take(), slot.take())
    {
        shared.push(Item::Early(connection), slot);
    }

    let finished = tokio::time::timeout_at(deadline, watch.wait_for(Option::is_some))
        .await
        .is_ok();
    let outcome = if finished {
        Some(established(&conn))
    } else {
        conn.close(0u32.into(), b"");
        None
    };
    shared.record(outcome.as_ref());
    match (held, slot) {
        (Some(connection), Some(slot)) => match outcome {
            Some(Ok(())) => shared.push(Item::Ready(connection), slot),
            Some(Err(failure)) => shared.push(Item::Failed(failure), slot),
            None => (),
        },
        _ => shared.settle(conn.stable_id(), outcome),
    }
}

/// Classifies a connection whose handshake has ended either way.
fn established(conn: &Connection) -> Result<(), Failure> {
    match conn.close_reason() {
        // The peer finished the handshake and has already said goodbye.
        None | Some(quinn::ConnectionError::ApplicationClosed(_)) => {
            protocol(conn).map(|_| ()).inspect_err(|_| {
                conn.close(0u32.into(), b"");
            })
        }
        Some(error) => Err(handshake(error)),
    }
}
