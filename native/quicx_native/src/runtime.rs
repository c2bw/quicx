use std::sync::{Arc, Mutex};
use tokio::runtime::{Builder, Handle, Runtime};
use tokio::sync::Semaphore;
use tokio_util::{
    sync::CancellationToken,
    task::{TaskTracker, task_tracker::TaskTrackerToken},
};

pub const DEFAULT_WORKERS: usize = 4;
pub const DEFAULT_BLOCKING_THREADS: usize = 8;
pub const DEFAULT_MAX_DNS_LOOKUPS: usize = 32;

#[derive(Clone, Copy)]
pub struct RuntimeConfig {
    pub workers: usize,
    /// Threads for reading certificates and building TLS configurations.
    pub max_blocking_threads: usize,
    /// Threads for name lookups, kept apart because a lookup can hang.
    pub max_dns_lookups: usize,
}

impl Default for RuntimeConfig {
    fn default() -> Self {
        Self {
            workers: DEFAULT_WORKERS,
            max_blocking_threads: DEFAULT_BLOCKING_THREADS,
            max_dns_lookups: DEFAULT_MAX_DNS_LOOKUPS,
        }
    }
}

pub struct Admission {
    pub handle: Handle,
    pub cancel: CancellationToken,
    pub ticket: TaskTrackerToken,
}

#[derive(Clone, Copy)]
pub struct Snapshot {
    pub config: RuntimeConfig,
    pub pending_operations: usize,
}

struct Pool {
    runtime: Runtime,
    cancel: CancellationToken,
    replies: TaskTracker,
    config: RuntimeConfig,
    tls: Arc<Semaphore>,
    dns: Arc<Semaphore>,
}

static POOL: Mutex<Option<Pool>> = Mutex::new(None);

pub fn start(config: RuntimeConfig) -> std::io::Result<()> {
    if POOL.lock().unwrap().is_some() {
        return Ok(());
    }
    // Thread creation can fail. Don't hold the registry lock across it.
    let runtime = Builder::new_multi_thread()
        .worker_threads(config.workers)
        .max_blocking_threads(config.max_blocking_threads + config.max_dns_lookups)
        .enable_all()
        .build()?;
    let mut slot = POOL.lock().unwrap();
    if slot.is_none() {
        *slot = Some(Pool {
            runtime,
            cancel: CancellationToken::new(),
            replies: TaskTracker::new(),
            tls: Arc::new(Semaphore::new(config.max_blocking_threads)),
            dns: Arc::new(Semaphore::new(config.max_dns_lookups)),
            config,
        });
    }
    Ok(())
}

pub fn worker() -> Option<Handle> {
    POOL.lock()
        .unwrap()
        .as_ref()
        .map(|p| p.runtime.handle().clone())
}

/// Which share of the blocking threads a job uses.
#[derive(Clone, Copy)]
pub enum Blocking {
    Tls,
    Dns,
}

/// Runs a blocking job once its share has a free thread. Callers wait their turn,
/// up to the deadline of their operation. A job that has started keeps its thread
/// even if the caller gives up, so it also keeps the permit.
pub async fn blocking<T: Send + 'static>(
    share: Blocking,
    job: impl FnOnce() -> T + Send + 'static,
) -> Option<T> {
    let semaphore = POOL.lock().unwrap().as_ref().map(|p| match share {
        Blocking::Tls => p.tls.clone(),
        Blocking::Dns => p.dns.clone(),
    })?;
    let permit = semaphore.acquire_owned().await.ok()?;
    tokio::task::spawn_blocking(move || {
        let _permit = permit;
        job()
    })
    .await
    .ok()
}

pub fn snapshot() -> Option<Snapshot> {
    POOL.lock().unwrap().as_ref().map(|p| Snapshot {
        config: p.config,
        pending_operations: p.replies.len(),
    })
}

// Reserve a reply while the pool is still registered. This also covers a
// scheduler that has entered submit but hasn't spawned the worker task yet.
pub fn acquire() -> Option<Admission> {
    POOL.lock().unwrap().as_ref().map(|p| Admission {
        handle: p.runtime.handle().clone(),
        cancel: p.cancel.clone(),
        ticket: p.replies.token(),
    })
}

pub fn shutdown() {
    let old = POOL.lock().unwrap().take();
    if let Some(pool) = old {
        pool.cancel.cancel();
        pool.replies.close();
        // Only wait for cancellation-safe jobs and their terminal replies.
        // Detached blocking operations (e.g. loading roots) are not tracked.
        pool.runtime.block_on(pool.replies.wait());
        super::resource::close_sockets();
        pool.runtime
            .shutdown_timeout(std::time::Duration::from_secs(2));
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn shutdown_waits_for_admitted_replies_and_restart_is_fresh() {
        start(RuntimeConfig::default()).unwrap();
        let admission = acquire().unwrap();
        let child = admission.cancel.child_token();
        let ticket = admission.ticket;
        let (tx, rx) = std::sync::mpsc::channel();
        let stopping = std::thread::spawn(shutdown);
        while worker().is_some() {
            std::thread::yield_now();
        }
        admission.handle.spawn(async move {
            child.cancelled().await;
            tx.send(()).unwrap();
            drop(ticket);
        });
        stopping.join().unwrap();
        rx.try_recv().unwrap();
        assert!(acquire().is_none());
        let custom = RuntimeConfig {
            workers: 2,
            max_blocking_threads: 1,
            max_dns_lookups: 1,
        };
        start(custom).unwrap();
        let snap = snapshot().unwrap();
        assert_eq!(snap.config.workers, 2);
        hung_lookups_leave_tls_alone();
        assert!(!acquire().unwrap().cancel.is_cancelled());
        shutdown();
    }

    /// Shares the pool with the test above, because there is only one per process.
    fn hung_lookups_leave_tls_alone() {
        let (release, hang) = std::sync::mpsc::channel::<()>();
        let (started, running) = tokio::sync::oneshot::channel();
        worker().unwrap().block_on(async {
            let wait = std::time::Duration::from_millis(200);
            let hung = tokio::spawn(blocking(Blocking::Dns, move || {
                started.send(()).unwrap();
                hang.recv()
            }));
            running.await.unwrap();
            let queued = tokio::time::timeout(wait, blocking(Blocking::Dns, || ())).await;
            assert!(queued.is_err());
            let tls = tokio::time::timeout(wait, blocking(Blocking::Tls, || 7)).await;
            assert_eq!(tls.unwrap(), Some(7));
            // Giving up on a lookup must not hand its thread to another one.
            hung.abort();
            let queued = tokio::time::timeout(wait, blocking(Blocking::Dns, || ())).await;
            assert!(queued.is_err());
            release.send(()).unwrap();
            assert_eq!(blocking(Blocking::Dns, || 8).await, Some(8));
        });
    }
}
