mod backlog;
mod closing;
mod config;
mod datagram;
mod demand;
mod endpoint;
mod event;
mod frames;
mod padding;
mod payload;
mod qlog;
mod resource;
mod runtime;
mod session;
mod socket;
mod stats;
mod stops;
mod stream;
mod tls;
use config::Config;
use event::*;
use futures_util::FutureExt;
use payload::Payload;
use quinn::{Connection, Endpoint, VarInt};
use resource::*;
use rustler::{
    Atom, Binary, Encoder, Env, LocalPid, Monitor, NifMap, NifUnitEnum, OwnedEnv, Resource,
    ResourceArc, Term,
};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::sync::Semaphore;
use tokio_util::sync::CancellationToken as Token;
use tokio_util::task::TaskTracker;

#[rustler::nif]
fn version() -> &'static str {
    env!("CARGO_PKG_VERSION")
}
#[derive(NifMap)]
struct Capabilities {
    nif: String,
    workers: usize,
    max_blocking_threads: usize,
    max_dns_lookups: usize,
    streams: bool,
    datagrams: bool,
    mtls: bool,
    cert_reload: bool,
    cert_pinning: bool,
    zero_rtt: bool,
    migration: bool,
    qlog: bool,
    padding: bool,
    keying_material: bool,
    congestion_controls: Vec<Atom>,
}
#[rustler::nif]
fn capabilities() -> Capabilities {
    let config = runtime::snapshot().map_or_else(Default::default, |s| s.config);
    Capabilities {
        nif: "2.16".into(),
        workers: config.workers,
        max_blocking_threads: config.max_blocking_threads,
        max_dns_lookups: config.max_dns_lookups,
        streams: true,
        datagrams: true,
        mtls: true,
        cert_reload: true,
        cert_pinning: true,
        zero_rtt: true,
        migration: true,
        qlog: true,
        padding: true,
        keying_material: true,
        congestion_controls: vec![cubic(), bbr(), new_reno()],
    }
}
#[rustler::nif]
fn new_session_store<'a>(env: Env<'a>, capacity: usize) -> Term<'a> {
    if !(1..=65_536).contains(&capacity) {
        return (error(), invalid_options()).encode(env);
    }
    let store = ResourceArc::new(tls::SessionStore::new(capacity));
    (ok(), SessionStoreTerm { resource: store }).encode(env)
}
#[rustler::nif(schedule = "DirtyIo")]
fn start(workers: usize, max_blocking_threads: usize, max_dns_lookups: usize) -> Atom {
    if !(1..=256).contains(&workers)
        || !(1..=512).contains(&max_blocking_threads)
        || !(1..=512).contains(&max_dns_lookups)
    {
        return invalid_options();
    }
    let config = runtime::RuntimeConfig {
        workers,
        max_blocking_threads,
        max_dns_lookups,
    };
    match runtime::start(config) {
        Ok(()) => ok(),
        Err(_) => internal(),
    }
}
#[rustler::nif(schedule = "DirtyIo")]
fn shutdown() -> Atom {
    runtime::shutdown();
    ok()
}
rustler::init!("Elixir.Quicx.Native");
rustler::atoms! {
    quicx, chunk="data", packet="datagram", passive, finished, disabled,
    unsupported, too_large, queue_full, partial, reset, stopped,
    eof, wrong_direction, client, server, bidi, uni,
    ok, error, closed, busy, quicx_reply, timeout,
    invalid_options, tls, dns, bind, not_owner, invalid_owner,
    internal, peer_closed, invalid_handle, transport,
    cubic, bbr, new_reno, zero_rtt_rejected,
    address_family, stream_atom="stream", streams_passive, qlog,
    // TLS failures
    cert_unreadable, cert_invalid, key_unreadable, key_invalid, key_mismatch,
    ca_unreadable, ca_invalid, no_trusted_roots, keylog,
    // TLS alerts, spelled as in RFC 8446
    unexpected_message, bad_record_mac, record_overflow, handshake_failure,
    bad_certificate, unsupported_certificate, certificate_revoked,
    certificate_expired, certificate_unknown, illegal_parameter, unknown_ca,
    access_denied, decode_error, decrypt_error, protocol_version,
    insufficient_security, internal_error, user_canceled, missing_extension,
    unsupported_extension, unrecognized_name, bad_certificate_status_response,
    unknown_psk_identity, certificate_required, no_application_protocol,
    unknown_alert,
}
#[derive(NifUnitEnum, Clone, Copy, PartialEq)]
enum Op {
    Active,
    ActiveStreams,
    NotifyClose,
    NotifyStop,
    Stats,
    SendDatagram,
    RecvDatagram,
    MaxDatagramSize,
    OpenUni,
    OpenBidi,
    AcceptStream,
    Write,
    Recv,
    Finish,
    Priority,
    Reset,
    StopSending,
    WaitDelivered,
    Drain,
    Listen,
    OpenClient,
    Connect,
    ConnectEarly,
    Accept,
    AcceptEarly,
    WaitHandshake,
    ExportKey,
    Migrate,
    ReloadCerts,
    StopAccepting,
    Peername,
    Sockname,
    NegotiatedProtocol,
    Peercert,
    Peercerts,
    CloseReason,
    WaitClosed,
    Close,
    Transfer,
}

struct Request(Token);
#[rustler::resource_impl]
impl Resource for Request {
    fn down(&self, _: Env, _: LocalPid, _: Monitor) {
        self.0.cancel()
    }
}

struct Job {
    progress: usize,
    op: Op,
    handle: Option<Handle>,
    cfg: Option<Config>,
    arg: i64,
    data: Payload,
    caller: LocalPid,
    target: LocalPid,
    root: Token,
}
impl Job {
    /// Adds how much was written before a failure.
    fn outcome(&self, result: Outcome) -> Outcome {
        result.map_err(|failure| match self.progress {
            0 => failure,
            sent => Failure::Partial(sent, Box::new(failure)),
        })
    }
    async fn run(&mut self) -> Outcome {
        let Some(h) = self.handle.clone() else {
            return endpoint::create(self).await;
        };
        if self.op == Op::Close {
            self.data.with(|reason| h.close(self.arg as u64, reason));
            return Ok(Value::Ok);
        }
        if self.op == Op::WaitClosed {
            let err = h.conn()?.closed().await;
            return Ok(Value::CloseInfo(err.into()));
        }
        if h.stop.is_cancelled() {
            return Err(closed().into());
        }
        match self.op {
            Op::Connect => endpoint::connect_via(self, h, false).await,
            Op::ConnectEarly => endpoint::connect_via(self, h, true).await,
            Op::ReloadCerts => endpoint::reload_certs(self, &h).await,
            Op::Migrate => endpoint::migrate(self, &h),
            Op::StopAccepting => {
                let code = self.arg as u64;
                self.data
                    .with(|reason| endpoint::stop_accepting(&h, code, reason))
            }
            Op::WaitHandshake => endpoint::wait_handshake(&h).await,
            Op::ExportKey => {
                let len = self.arg as usize;
                endpoint::wait_handshake(&h).await?;
                self.data.with(|input| endpoint::export_key(&h, input, len))
            }
            Op::OpenUni | Op::OpenBidi | Op::AcceptStream => {
                stream::open(&h, self.op, self.caller).await
            }
            Op::Recv => match h.kind.as_ref() {
                Kind::Channel(s) => {
                    s.read(if self.arg == 0 {
                        h.cfg.chunk_size
                    } else {
                        h.cfg.chunk_size.min(self.arg as usize)
                    })
                    .await
                }
                _ => Err(invalid_handle().into()),
            },
            Op::Write | Op::Finish | Op::Priority | Op::Reset | Op::StopSending => {
                match h.kind.as_ref() {
                    Kind::Channel(s) => {
                        s.operate(self.op, self.arg, &mut self.data, &mut self.progress)
                            .await
                    }
                    _ => Err(invalid_handle().into()),
                }
            }
            Op::WaitDelivered => match h.kind.as_ref() {
                Kind::Channel(s) => s.delivered().await,
                _ => Err(invalid_handle().into()),
            },
            Op::Drain => {
                let conn = h.conn()?;
                h.deliveries.wait().await;
                match conn.close_reason() {
                    Some(error) => Err(error.into()),
                    None => Ok(Value::Ok),
                }
            }
            Op::Active => demand::set(&h, self.caller, self.arg).await,
            Op::ActiveStreams => demand::set_streams(&h, self.caller, self.arg).await,
            Op::NotifyClose => demand::set_close_notify(&h, self.caller, &self.root, self.arg != 0),
            Op::NotifyStop => demand::set_stop_notify(&h, self.caller, self.arg != 0),
            Op::SendDatagram => datagram::send(&h, self.data.with(<[u8]>::to_vec)).await,
            Op::RecvDatagram => datagram::read(&h).await,
            Op::Transfer => transfer(&h, self.caller, self.target),
            Op::Accept => endpoint::accept(&h, self.caller, false).await,
            Op::AcceptEarly => endpoint::accept(&h, self.caller, true).await,
            _ => Err(invalid_handle().into()),
        }
    }
}

// Non-blocking metadata queries execute directly on the calling scheduler
// without consuming a Tokio task or admission slot.
#[rustler::nif]
fn query<'a>(env: Env<'a>, op: Op, handle: Handle) -> Term<'a> {
    let outcome = match runtime::snapshot() {
        None => Err(closed().into()),
        Some(_) if op == Op::CloseReason => handle
            .conn()
            .map(|c| {
                Value::CloseInfo(match c.close_reason() {
                    Some(err) => err.into(),
                    None => CloseInfo::Open,
                })
            })
            .map_err(Into::into),
        Some(_) if handle.stop.is_cancelled() => Err(closed().into()),
        Some(snap) => match op {
            Op::Sockname => Ok(Value::Addr(handle.local_addr())),
            Op::Peername => handle
                .conn()
                .map(|c| Value::Addr(c.remote_address()))
                .map_err(Into::into),
            Op::NegotiatedProtocol => handle
                .conn()
                .map_err(Into::into)
                .and_then(endpoint::protocol)
                .map(|info| Value::Bytes(info.into())),
            Op::Peercert => handle
                .conn()
                .map(|c| Value::OptBytes(tls::peer_certs(c).into_iter().next()))
                .map_err(Into::into),
            Op::Peercerts => handle
                .conn()
                .map(|c| Value::BytesList(tls::peer_certs(c)))
                .map_err(Into::into),
            Op::MaxDatagramSize => datagram::max_size(&handle),
            Op::Stats => stats::snapshot(&handle, snap),
            _ => Err(invalid_handle().into()),
        },
    };
    encode(env, &outcome)
}

/// The most that is written on the caller's scheduler. Larger writes gain nothing
/// from it, and would hold up other processes for longer.
const MAX_DIRECT: usize = 16384;

/// Runs a small write right away if it can finish without waiting. Handing it to a
/// worker and back takes several times longer than the write itself. Otherwise,
/// `job` remembers what was written, so that a worker can go on from there.
fn try_direct(job: &mut Job, runtime: &tokio::runtime::Handle) -> Option<Outcome> {
    if !matches!(job.op, Op::Write | Op::Finish | Op::SendDatagram) || job.data.len() > MAX_DIRECT {
        return None;
    }
    let _guard = runtime.enter();
    let result = std::panic::AssertUnwindSafe(job.run())
        .catch_unwind()
        .now_or_never()?;
    Some(job.outcome(result.unwrap_or_else(|_| Err(internal().into()))))
}

// Returns `ok` if the reply will arrive as a message, `{quicx_reply, Result}` if the
// operation is already done, and otherwise the reason it was not started.
//
// The timer, cancellation and I/O future share one poll loop. Only the winning
// branch can send a reply. The environment owns just the operation reference.
#[rustler::nif]
#[allow(clippy::too_many_arguments)]
fn submit<'a>(
    env: Env<'a>,
    reference: rustler::Reference,
    op: Op,
    handle: Option<Handle>,
    cfg: Option<Config>,
    arg: i64,
    data: Term<'a>,
    ms: Option<u32>,
    target: LocalPid,
) -> Term<'a> {
    match start_job(env, reference, op, handle, cfg, arg, data, ms, target) {
        Ok(None) => ok().encode(env),
        Ok(Some(result)) => (quicx_reply(), encode(env, &result)).encode(env),
        Err(reason) => reason.encode(env),
    }
}

#[allow(clippy::too_many_arguments)]
fn start_job<'a>(
    env: Env<'a>,
    reference: rustler::Reference,
    op: Op,
    handle: Option<Handle>,
    cfg: Option<Config>,
    arg: i64,
    data: Term<'a>,
    ms: Option<u32>,
    target: LocalPid,
) -> Result<Option<Outcome>, Atom> {
    let data = Payload::new(data).ok_or_else(invalid_options)?;
    let admission = runtime::acquire().ok_or_else(closed)?;
    let caller = env.pid();
    let permit = if let Some(h) = &handle {
        if h.stop.is_cancelled() && !matches!(op, Op::Close | Op::WaitClosed) {
            return Err(closed());
        }
        if op == Op::AcceptStream && h.active_streams.lock().unwrap().is_some() {
            return Err(busy());
        }
        let gate = match op {
            Op::Write | Op::Finish | Op::Priority => Some(&h.writer),
            Op::Recv | Op::RecvDatagram => Some(&h.reader),
            _ => None,
        };
        if let Some(gate) = gate {
            // Only ever held for a moment, by the stream's other user.
            let owner = h.owner.lock().unwrap();
            if matches!(op, Op::Recv | Op::RecvDatagram)
                && owner.is_none_or(|(pid, _)| pid != caller)
            {
                return Err(not_owner());
            }
            let Ok(permit) = gate.clone().try_acquire_owned() else {
                return Err(busy());
            };
            Some(permit)
        } else {
            None
        }
    } else {
        None
    };
    let mut job = Job {
        progress: 0,
        op,
        handle,
        cfg,
        arg,
        data,
        caller,
        target,
        root: admission.cancel.clone(),
    };
    if let Some(result) = try_direct(&mut job, &admission.handle) {
        return Ok(Some(result));
    }
    let root = admission.cancel;
    let ticket = admission.ticket;
    let req = ResourceArc::new(Request(root.child_token()));
    if req.monitor(Some(env), &caller).is_none() {
        return Err(closed());
    }
    let mut reply = OwnedEnv::new();
    let id = reply.save(reference);
    let deadline = ms.map(|n| tokio::time::Instant::now() + Duration::from_millis(n.into()));
    let cancel = job
        .handle
        .as_ref()
        .filter(|_| !matches!(op, Op::Close | Op::WaitClosed))
        .map(|h| h.stop.clone())
        .unwrap_or_default();
    admission.handle.spawn(async move {
        let timer = async {
            match deadline {
                Some(d) => tokio::time::sleep_until(d).await,
                None => std::future::pending().await,
            }
        };
        let result = tokio::select! {
            biased;
            _ = req.0.cancelled() => Err(closed().into()),
            _ = cancel.cancelled() => Err(closed().into()),
            result = std::panic::AssertUnwindSafe(job.run()).catch_unwind() =>
                result.unwrap_or_else(|_| Err(internal().into())),
            _ = timer => Err(timeout().into())
        };
        let result = job.outcome(result);
        drop((job, permit));
        let _ = reply.send_and_clear(&caller, |e| {
            (quicx_reply(), id.load(e), encode(e, &result)).encode(e)
        });
        drop(ticket);
    });
    Ok(None)
}
