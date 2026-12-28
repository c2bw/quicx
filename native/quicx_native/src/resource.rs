use super::*;
use closing::Closing;
use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::{LazyLock, Weak};

// Application shutdown must release UDP sockets even when a BEAM process
// retains a stale handle. Weak entries never extend a resource's lifetime.
static SOCKETS: LazyLock<Mutex<HashMap<usize, Weak<Kind>>>> =
    LazyLock::new(|| Mutex::new(HashMap::new()));

const CLOSE_GRACE: Duration = Duration::from_secs(5);

pub fn close_sockets() {
    let sockets = std::mem::take(&mut *SOCKETS.lock().unwrap());
    for weak in sockets.into_values() {
        if let Some(kind) = weak.upgrade() {
            State::close_kind(&kind, &Token::new(), 0, b"");
        }
    }
}
/// Holds a handle until it is closed, which its owner's exit also does. Without
/// this, garbage collection could close a socket or connection that is in use.
/// Connections that ended by themselves are let go, so none pile up.
async fn hold(h: Handle) {
    let ended = async {
        match h.conn() {
            Ok(conn) => drop(conn.closed().await),
            Err(_) => std::future::pending().await,
        }
    };
    tokio::select! {
        _ = h.stop.cancelled() => (),
        _ = ended => ()
    }
}
/// Keeps a connection whose endpoint is closing until it has heard so. Quinn
/// closes a dropped connection with code 0, which would hide the real one.
fn await_close(conn: Connection) {
    if let Some(pool) = runtime::worker() {
        pool.spawn(async move {
            let _ = tokio::time::timeout(CLOSE_GRACE, conn.closed()).await;
        });
    }
}
impl Drop for State {
    fn drop(&mut self) {
        if let Kind::Session(conn, _, _) = self.kind.as_ref()
            && conn.close_reason().is_none()
        {
            if self.stop.is_cancelled() {
                await_close(conn.clone());
            } else {
                // Its owner was gone before it could be handed over.
                closing::prepare(conn);
                conn.close(
                    VarInt::from_u64(self.cfg.exit_code).unwrap_or_default(),
                    b"",
                );
            }
        }
        if self.parent_handle_ref.is_none() {
            SOCKETS
                .lock()
                .unwrap()
                .remove(&(Arc::as_ptr(&self.kind) as usize));
        }
    }
}

pub type Handle = ResourceArc<State>;
pub type HandshakeWatch = tokio::sync::watch::Receiver<Option<bool>>;

pub struct Socket {
    pub endpoint: Mutex<Option<Endpoint>>,
    pub closing: Closing,
}
impl Socket {
    pub fn new(endpoint: Endpoint, closing: Closing) -> Self {
        Self {
            endpoint: Mutex::new(Some(endpoint)),
            closing,
        }
    }
}

pub enum Kind {
    Listener(Socket, Arc<tls::CertResolver>, backlog::Backlog),
    Client(Socket),
    Session(Connection, Mutex<Option<Endpoint>>, Option<HandshakeWatch>),
    Channel(Arc<stream::Stream>),
}
pub struct State {
    parent_handle_ref: Option<Handle>,
    pub kind: Arc<Kind>,
    pub addr: SocketAddr,
    pub cfg: Arc<Config>,
    pub stop: Token,
    /// Cancelled once the listener behind this handle stops accepting.
    pub draining: Token,
    pub delivery: Mutex<()>,
    pub active: Mutex<Option<Token>>,
    pub active_streams: Mutex<Option<Token>>,
    /// Armed while the owner waits for a connection to close, or for the peer to
    /// stop a stream.
    pub notify: Mutex<Option<Token>>,
    pub full: std::sync::atomic::AtomicU64,
    pub reader: Arc<Semaphore>,
    pub stream_reader: Arc<Semaphore>,
    pub writer: Arc<Semaphore>,
    /// Finished streams of this connection that the peer has yet to acknowledge.
    pub deliveries: TaskTracker,
    pub owner: Mutex<Option<(LocalPid, Monitor)>>,
}
#[rustler::resource_impl]
impl Resource for State {
    fn down(&self, _: Env, _: LocalPid, monitor: Monitor) {
        let mut owner = self.owner.lock().unwrap();
        if owner.is_some_and(|(_, m)| monitor == m) {
            owner.take();
            let kind = self.kind.clone();
            let token = self.stop.clone();
            if token.is_cancelled() {
                // Already closing, with a code of its own.
                return;
            }
            let code = self.cfg.exit_code;
            if let Some(pool) = runtime::worker() {
                pool.spawn(async move {
                    Self::close_kind(&kind, &token, code, b"");
                });
            }
        }
    }
}
impl State {
    pub fn create(
        parent_handle: Option<Handle>,
        kind: Kind,
        addr: SocketAddr,
        cfg: Arc<Config>,
        parent: &Token,
        pid: LocalPid,
    ) -> Outcome {
        let h = Self::build(parent_handle, kind, addr, cfg, parent, pid)?;
        Ok(Value::Handle(h))
    }

    pub fn build(
        parent_handle: Option<Handle>,
        kind: Kind,
        addr: SocketAddr,
        cfg: Arc<Config>,
        parent: &Token,
        pid: LocalPid,
    ) -> Result<Handle, Atom> {
        let draining = match (&kind, &parent_handle) {
            (Kind::Listener(_, _, backlog), _) => backlog.draining.clone(),
            (_, Some(parent)) => parent.draining.clone(),
            _ => Token::new(),
        };
        let deliveries = TaskTracker::new();
        // A closed tracker still accepts tasks, and lets waiters see it empty.
        deliveries.close();
        let h = ResourceArc::new(State {
            parent_handle_ref: parent_handle,
            kind: Arc::new(kind),
            addr,
            cfg,
            stop: parent.child_token(),
            draining,
            delivery: Mutex::new(()),
            active: Mutex::new(None),
            active_streams: Mutex::new(None),
            notify: Mutex::new(None),
            full: Default::default(),
            reader: Arc::new(Semaphore::new(1)),
            stream_reader: Arc::new(Semaphore::new(1)),
            writer: Arc::new(Semaphore::new(1)),
            deliveries,
            owner: Mutex::new(None),
        });
        {
            let mut lock = h.owner.lock().unwrap();
            *lock = Some((pid, h.monitor(None, &pid).ok_or_else(invalid_owner)?));
        }
        // Streams are left out. Dropping one resets it, so that a peer never waits
        // for the rest of a stream that nobody will finish.
        if !matches!(h.kind.as_ref(), Kind::Channel(_)) {
            tokio::spawn(hold(h.clone()));
        }
        if h.parent_handle_ref.is_none() {
            SOCKETS
                .lock()
                .unwrap()
                .insert(Arc::as_ptr(&h.kind) as usize, Arc::downgrade(&h.kind));
        }
        Ok(h)
    }

    pub fn local_addr(&self) -> SocketAddr {
        let live = match self.kind.as_ref() {
            Kind::Listener(Socket { endpoint: e, .. }, _, _)
            | Kind::Client(Socket { endpoint: e, .. })
            | Kind::Session(_, e, _) => e
                .lock()
                .unwrap()
                .as_ref()
                .and_then(|ep| ep.local_addr().ok()),
            Kind::Channel(_) => None,
        };
        if let Some(addr) = live {
            return addr;
        }
        if let Some(parent) = &self.parent_handle_ref {
            return parent.local_addr();
        }
        self.addr
    }

    pub fn parent(&self) -> Option<&Handle> {
        self.parent_handle_ref.as_ref()
    }
    pub fn conn(&self) -> Result<&Connection, Atom> {
        match self.kind.as_ref() {
            Kind::Session(c, _, _) => Ok(c),
            _ => Err(invalid_handle()),
        }
    }
    pub fn close(&self, code: u64, reason: &[u8]) {
        Self::close_kind(&self.kind, &self.stop, code, reason);
    }
    fn close_kind(kind: &Kind, stop: &Token, code: u64, reason: &[u8]) {
        stop.cancel();
        let code = VarInt::from_u64(code).unwrap_or_default();
        match kind {
            Kind::Listener(socket, _, _) | Kind::Client(socket) => {
                if let Some(e) = socket.endpoint.lock().unwrap().take() {
                    socket.closing.start();
                    e.close(code, reason)
                }
            }
            Kind::Session(c, e, _) => {
                closing::prepare(c);
                c.close(code, reason);
                e.lock().unwrap().take();
            }
            Kind::Channel(s) => {
                s.abort();
                let s = s.clone();
                if let Some(pool) = runtime::worker() {
                    pool.spawn(async move {
                        s.discard().await;
                    });
                }
            }
        }
    }
}
pub fn transfer(h: &Handle, from: LocalPid, to: LocalPid) -> Outcome {
    let _delivery = h.delivery.lock().unwrap();
    let mut lock = h.owner.lock().unwrap();
    let (pid, old) = lock.ok_or_else(closed)?;
    if pid != from {
        return Err(not_owner().into());
    }
    if h.reader.available_permits() == 0
        || h.writer.available_permits() == 0
        || h.stream_reader.available_permits() == 0
        || h.notify.lock().unwrap().is_some()
    {
        return Err(busy().into());
    }
    let monitor = h.monitor(None, &to).ok_or_else(invalid_owner)?;
    *lock = Some((to, monitor));
    drop(lock);
    h.demonitor(None, &old);
    Ok(Value::Ok)
}
