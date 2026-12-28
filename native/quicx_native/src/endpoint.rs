use super::*;
use backlog::Backlog;
use closing::Closing;
use config::PerPeer;
use futures_util::stream::{FuturesUnordered, StreamExt};
use runtime::Blocking;
use std::net::{IpAddr, SocketAddr, ToSocketAddrs};

const HAPPY_EYEBALLS_DELAY: Duration = Duration::from_millis(250);
const MAX_CONNECT_CANDIDATES: usize = 4;

pub fn track_handshake(accepted: quinn::ZeroRttAccepted) -> HandshakeWatch {
    let (tx, rx) = tokio::sync::watch::channel(None);
    tokio::spawn(async move {
        let ok = accepted.await;
        let _ = tx.send(Some(ok));
    });
    rx
}

pub async fn create(job: &mut Job) -> Outcome {
    let cfg = Arc::new(job.cfg.take().ok_or_else(invalid_options)?);
    match job.op {
        Op::OpenClient => {
            let addr = cfg.bind_addr()?;
            let e = socket::endpoint(None, addr, cfg.buffers())?;
            let local = e.local_addr().map_err(|_| bind())?;
            State::create(
                None,
                Kind::Client(Socket::new(e, Closing::default())),
                local,
                cfg,
                &job.root,
                job.caller,
            )
        }
        Op::Listen => {
            let c = cfg.clone();
            let closing = Closing::default();
            let flag = closing.clone();
            let (server, addr, resolver, per_peer) = runtime::blocking(Blocking::Tls, move || {
                let (server, addr, resolver) = c.server(&flag)?;
                let per_peer = PerPeer::new(server, c, flag)?;
                Ok::<_, Failure>((per_peer.shared(), addr, resolver, per_peer))
            })
            .await
            .ok_or_else(internal)??;
            let e = socket::endpoint(Some(server), addr, cfg.buffers())?;
            let addr = e.local_addr().map_err(|_| bind())?;
            let backlog = Backlog::start(e.clone(), cfg.limits(), per_peer, &job.root);
            State::create(
                None,
                Kind::Listener(Socket::new(e, closing), resolver, backlog),
                addr,
                cfg,
                &job.root,
                job.caller,
            )
        }
        Op::Connect => connect(job, cfg, None, false).await,
        Op::ConnectEarly => connect(job, cfg, None, true).await,
        _ => Err(invalid_handle().into()),
    }
}

pub async fn connect_via(job: &mut Job, client_handle: Handle, zero_rtt: bool) -> Outcome {
    let cfg = Arc::new(job.cfg.take().ok_or_else(invalid_options)?);
    let Kind::Client(socket) = client_handle.kind.as_ref() else {
        return Err(invalid_handle().into());
    };
    let shared = socket.endpoint.lock().unwrap().clone().ok_or_else(closed)?;
    connect(job, cfg, Some((client_handle, shared)), zero_rtt).await
}

async fn connect(
    job: &mut Job,
    cfg: Arc<Config>,
    shared: Option<(Handle, Endpoint)>,
    zero_rtt: bool,
) -> Outcome {
    let c = cfg.clone();
    let closing = match shared.as_ref().map(|(parent, _)| parent.kind.as_ref()) {
        Some(Kind::Client(socket)) => socket.closing.clone(),
        _ => Closing::default(),
    };
    let client_cfg = runtime::blocking(Blocking::Tls, move || {
        Ok::<_, Failure>(PerPeer::new(c.client()?, c, closing)?)
    })
    .await
    .ok_or_else(internal)??;

    let resolved = resolve(&cfg.host, cfg.port).await?;

    let candidates = match &shared {
        Some((_, ep)) => {
            let local = ep.local_addr().map_err(|_| bind())?.ip();
            let reachable = interleave_families(reachable_from(local, resolved), usize::MAX);
            if reachable.is_empty() {
                return Err(address_family().into());
            }
            reachable
                .into_iter()
                .take(MAX_CONNECT_CANDIDATES)
                .map(|addr| address_for(local, addr))
                .collect()
        }
        None => interleave_families(resolved, MAX_CONNECT_CANDIDATES),
    };

    let shared_ep = shared.as_ref().map(|(_, ep)| ep.clone());
    let (conn, owned_ep, addr, watch, used_0rtt) = if zero_rtt {
        connect_with_0rtt(client_cfg, &cfg.server_name, candidates, shared_ep).await?
    } else {
        let (conn, owned_ep, addr) =
            race_connect(client_cfg, &cfg.server_name, candidates, shared_ep).await?;
        (conn, owned_ep, addr, None, false)
    };

    let handle = match shared {
        Some((parent_handle, _)) => State::build(
            Some(parent_handle.clone()),
            Kind::Session(conn, Mutex::new(None), watch),
            addr,
            cfg,
            &parent_handle.stop,
            job.caller,
        )?,
        None => State::build(
            None,
            Kind::Session(conn, Mutex::new(owned_ep), watch),
            addr,
            cfg,
            &job.root,
            job.caller,
        )?,
    };

    if zero_rtt {
        Ok(Value::HandleFlag(handle, used_0rtt))
    } else {
        Ok(Value::Handle(handle))
    }
}

async fn connect_with_0rtt(
    client_cfg: PerPeer<Arc<dyn quinn::crypto::ClientConfig>>,
    server_name: &str,
    candidates: Vec<SocketAddr>,
    shared: Option<Endpoint>,
) -> Result<
    (
        Connection,
        Option<Endpoint>,
        SocketAddr,
        Option<HandshakeWatch>,
        bool,
    ),
    Failure,
> {
    let mut iter = candidates.into_iter();
    let first = iter.next().ok_or_else(dns)?;
    let (ep, owned) = match shared.clone() {
        Some(ep) => (ep, None),
        None => {
            let ep = socket::client(first, client_cfg.cfg.buffers())?;
            (ep.clone(), Some(ep))
        }
    };
    let connecting = ep
        .connect_with(client_cfg.config(first), first, server_name)
        .map_err(|_| invalid_options())?;
    match connecting.into_0rtt() {
        Ok((conn, accepted)) => {
            let local_addr = ep.local_addr().map_err(|_| bind())?;
            Ok((
                conn,
                owned,
                local_addr,
                Some(track_handshake(accepted)),
                true,
            ))
        }
        Err(connecting) => {
            let first_attempt = async move {
                let conn = connecting.await.map_err(handshake)?;
                protocol(&conn)?;
                let local_addr = ep.local_addr().map_err(|_| bind())?;
                Ok((conn, owned, local_addr))
            };
            let rest: Vec<SocketAddr> = iter.collect();
            if rest.is_empty() {
                let (conn, owned_ep, local_addr) = first_attempt.await?;
                Ok((conn, owned_ep, local_addr, None, false))
            } else {
                let (conn, owned_ep, local_addr) =
                    race_with_first(first_attempt, client_cfg, server_name, rest, shared).await?;
                Ok((conn, owned_ep, local_addr, None, false))
            }
        }
    }
}

async fn resolve(host: &str, port: u16) -> Result<Vec<SocketAddr>, Atom> {
    // Numeric addresses must not queue behind slow lookups.
    if let Ok(ip) = host.parse::<IpAddr>() {
        return Ok(vec![SocketAddr::new(ip, port)]);
    }
    let host = host.to_string();
    let found = runtime::blocking(Blocking::Dns, move || {
        (host.as_str(), port)
            .to_socket_addrs()
            .map(|addrs| addrs.collect::<Vec<_>>())
    })
    .await
    .ok_or_else(internal)?;
    match found {
        Ok(addrs) if !addrs.is_empty() => Ok(addrs),
        _ => Err(dns()),
    }
}

/// An IPv6 wildcard socket is dual-stack. Any other reaches only its own family.
fn reachable_from(local: IpAddr, addrs: Vec<SocketAddr>) -> Vec<SocketAddr> {
    let dual_stack = local.is_ipv6() && local.is_unspecified();
    addrs
        .into_iter()
        .filter(|addr| dual_stack || addr.is_ipv4() == local.is_ipv4())
        .collect()
}

/// IPv6 sockets address IPv4 hosts as `::ffff:a.b.c.d`.
fn address_for(local: IpAddr, addr: SocketAddr) -> SocketAddr {
    match addr.ip() {
        IpAddr::V4(ip) if local.is_ipv6() => {
            SocketAddr::new(ip.to_ipv6_mapped().into(), addr.port())
        }
        _ => addr,
    }
}

/// Alternates between IPv4 and IPv6. The system sorts addresses by how well it
/// can reach them, so its first one decides which family goes first. Loopback
/// names start with IPv4, because listeners bind to that by default.
fn interleave_families(addrs: Vec<SocketAddr>, limit: usize) -> Vec<SocketAddr> {
    let loopback = addrs.iter().all(|addr| addr.ip().is_loopback());
    let v4_first = loopback || addrs.first().is_some_and(SocketAddr::is_ipv4);
    let mut preferred = Vec::new();
    let mut other = Vec::new();
    for addr in addrs {
        let family = if addr.is_ipv4() == v4_first {
            &mut preferred
        } else {
            &mut other
        };
        if !family.contains(&addr) {
            family.push(addr);
        }
    }
    let mut out = Vec::with_capacity(limit.min(preferred.len() + other.len()));
    let mut preferred = preferred.into_iter();
    let mut other = other.into_iter();
    while out.len() < limit {
        match (preferred.next(), other.next()) {
            (Some(a), Some(b)) => {
                out.push(a);
                if out.len() < limit {
                    out.push(b);
                }
            }
            (Some(a), None) => out.push(a),
            (None, Some(b)) => out.push(b),
            (None, None) => break,
        }
    }
    out
}

async fn attempt_connect(
    client_cfg: PerPeer<Arc<dyn quinn::crypto::ClientConfig>>,
    server_name: String,
    addr: SocketAddr,
    shared: Option<Endpoint>,
) -> Result<(Connection, Option<Endpoint>, SocketAddr), Failure> {
    let (ep, owned) = match shared {
        Some(ep) => (ep, None),
        None => {
            let ep = socket::client(addr, client_cfg.cfg.buffers())?;
            (ep.clone(), Some(ep))
        }
    };
    let connecting = ep
        .connect_with(client_cfg.config(addr), addr, &server_name)
        .map_err(|_| invalid_options())?;
    let conn = connecting.await.map_err(handshake)?;
    protocol(&conn)?;
    let local_addr = ep.local_addr().map_err(|_| bind())?;
    Ok((conn, owned, local_addr))
}

type ConnectFuture = std::pin::Pin<
    Box<
        dyn std::future::Future<
                Output = Result<(Connection, Option<Endpoint>, SocketAddr), Failure>,
            > + Send,
    >,
>;

async fn race_with_first(
    first: impl std::future::Future<
        Output = Result<(Connection, Option<Endpoint>, SocketAddr), Failure>,
    > + Send
    + 'static,
    client_cfg: PerPeer<Arc<dyn quinn::crypto::ClientConfig>>,
    server_name: &str,
    rest: Vec<SocketAddr>,
    shared: Option<Endpoint>,
) -> Result<(Connection, Option<Endpoint>, SocketAddr), Failure> {
    let mut remaining = rest.into_iter();
    let mut in_flight: FuturesUnordered<ConnectFuture> = FuturesUnordered::new();
    let mut last_err: Option<Failure> = None;
    in_flight.push(Box::pin(first));

    loop {
        if in_flight.is_empty() {
            let Some(next_addr) = remaining.next() else {
                return Err(last_err.unwrap_or_else(|| transport().into()));
            };
            in_flight.push(Box::pin(attempt_connect(
                client_cfg.clone(),
                server_name.to_string(),
                next_addr,
                shared.clone(),
            )));
            continue;
        }

        let has_more = remaining.len() > 0;
        let next_attempt = tokio::select! {
            biased;
            res = in_flight.next() => res,
            _ = tokio::time::sleep(HAPPY_EYEBALLS_DELAY), if has_more => {
                if let Some(next_addr) = remaining.next() {
                    in_flight.push(Box::pin(attempt_connect(
                        client_cfg.clone(),
                        server_name.to_string(),
                        next_addr,
                        shared.clone(),
                    )));
                }
                continue;
            }
        };

        match next_attempt {
            Some(Ok(winner)) => return Ok(winner),
            Some(Err(err)) => {
                // A TLS failure or refusal proves a peer responded; fail fast
                // instead of waiting on unreachable alternate addresses.
                if matches!(&err, Failure::Tls(_))
                    || matches!(&err, Failure::Reason(a) if *a == transport())
                {
                    return Err(err);
                }
                last_err = Some(err);
                if let Some(next_addr) = remaining.next() {
                    in_flight.push(Box::pin(attempt_connect(
                        client_cfg.clone(),
                        server_name.to_string(),
                        next_addr,
                        shared.clone(),
                    )));
                }
            }
            None => return Err(last_err.unwrap_or_else(|| transport().into())),
        }
    }
}

async fn race_connect(
    client_cfg: PerPeer<Arc<dyn quinn::crypto::ClientConfig>>,
    server_name: &str,
    candidates: Vec<SocketAddr>,
    shared: Option<Endpoint>,
) -> Result<(Connection, Option<Endpoint>, SocketAddr), Failure> {
    let mut iter = candidates.into_iter();
    let first = iter.next().ok_or_else(dns)?;
    let rest: Vec<SocketAddr> = iter.collect();
    if rest.is_empty() {
        return attempt_connect(client_cfg, server_name.to_string(), first, shared).await;
    }
    race_with_first(
        attempt_connect(
            client_cfg.clone(),
            server_name.to_string(),
            first,
            shared.clone(),
        ),
        client_cfg,
        server_name,
        rest,
        shared,
    )
    .await
}

pub async fn reload_certs(job: &mut Job, h: &Handle) -> Outcome {
    let Kind::Listener(_, resolver, _) = h.kind.as_ref() else {
        return Err(invalid_handle().into());
    };
    let cfg = Arc::new(job.cfg.take().ok_or_else(invalid_options)?);
    let bundle = runtime::blocking(Blocking::Tls, move || cfg.cert_bundle())
        .await
        .ok_or_else(internal)??;
    resolver.reload(bundle);
    Ok(Value::Ok)
}

pub fn migrate(job: &mut Job, h: &Handle) -> Outcome {
    let cfg = job.cfg.take().ok_or_else(invalid_options)?;
    let ep = match h.kind.as_ref() {
        Kind::Client(Socket { endpoint: lock, .. }) | Kind::Session(_, lock, _) => {
            lock.lock().unwrap().clone().ok_or_else(invalid_handle)?
        }
        _ => return Err(invalid_handle().into()),
    };
    let current = ep.local_addr().map_err(|_| bind())?;
    let ip = cfg.optional_ip()?.unwrap_or_else(|| current.ip());
    let target = SocketAddr::new(ip, cfg.port);
    // Connections keep addressing their peers as before, and only some systems
    // send to an IPv4 address through an IPv6 socket.
    if ip.is_ipv4() != current.is_ipv4() {
        return Err(address_family().into());
    }
    let socket = socket::bind(target, h.cfg.buffers()).map_err(|_| bind())?;
    ep.rebind(socket).map_err(|_| bind())?;
    let local = ep.local_addr().map_err(|_| bind())?;
    Ok(Value::Addr(local))
}

pub async fn wait_handshake(h: &Handle) -> Outcome {
    let Kind::Session(conn, _, watch) = h.kind.as_ref() else {
        return Err(invalid_handle().into());
    };
    let accepted = match watch {
        None => false,
        Some(rx) => {
            let mut rx = rx.clone();
            let _ = rx.wait_for(|v| v.is_some()).await;
            rx.borrow().unwrap_or(false)
        }
    };
    if !accepted && let Some(err) = conn.close_reason() {
        return match CloseInfo::from(err) {
            CloseInfo::Tls(detail) => Err(Failure::Tls(detail)),
            CloseInfo::PeerClosed(code, _) => Err(Failure::Code(peer_closed(), code)),
            CloseInfo::Timeout => Err(timeout().into()),
            CloseInfo::Closed => Err(closed().into()),
            _ => Err(transport().into()),
        };
    }
    Ok(Value::Bool(accepted))
}

/// `input` is the length of the label in one byte, the label and the context.
pub fn export_key(h: &Handle, input: &[u8], len: usize) -> Outcome {
    let conn = h.conn()?;
    if let Some(err) = conn.close_reason() {
        return Err(err.into());
    }
    let (label, context) = input
        .split_first()
        .and_then(|(size, rest)| rest.split_at_checked((*size).into()))
        .ok_or_else(invalid_options)?;
    let mut key = vec![0; len];
    conn.export_keying_material(&mut key, label, context)
        .map_err(|_| unsupported())?;
    Ok(Value::Bytes(key.into()))
}

pub fn handshake(e: quinn::ConnectionError) -> Failure {
    // Peers can also fail a handshake without a TLS alert, e.g. by refusing it.
    match CloseInfo::from(e.clone()) {
        CloseInfo::Tls(detail) => Failure::Tls(detail),
        _ => e.into(),
    }
}

pub fn stop_accepting(h: &Handle, code: u64, reason: &[u8]) -> Outcome {
    let Kind::Listener(_, _, backlog) = h.kind.as_ref() else {
        return Err(invalid_handle().into());
    };
    backlog.stop_accepting(code, reason);
    Ok(Value::Ok)
}

pub async fn accept(h: &Handle, pid: LocalPid, zero_rtt: bool) -> Outcome {
    let Kind::Listener(_, _, backlog) = h.kind.as_ref() else {
        return Err(invalid_handle().into());
    };
    let accepted = backlog.accept(zero_rtt).await?;
    State::create(
        Some(h.clone()),
        Kind::Session(accepted.conn, Mutex::new(None), accepted.watch),
        h.local_addr(),
        h.cfg.clone(),
        &h.stop,
        pid,
    )
}

pub fn protocol(c: &Connection) -> Result<Vec<u8>, Failure> {
    session::protocol(c).ok_or_else(|| Failure::Tls(no_application_protocol()))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn families_alternate_in_the_order_of_the_system() {
        let [v4_a, v4_b, v6_a, v6_b, v4_local, v6_local] = [
            "192.0.2.1:1",
            "192.0.2.2:1",
            "[2001:db8::1]:1",
            "[2001:db8::2]:1",
            "127.0.0.1:1",
            "[::1]:1",
        ]
        .map(|addr| addr.parse::<SocketAddr>().unwrap());

        let ordered = interleave_families(vec![v4_a, v4_a, v4_b, v6_a, v6_b], 4);
        assert_eq!(ordered, vec![v4_a, v6_a, v4_b, v6_b]);
        let ordered = interleave_families(vec![v6_a, v6_b, v4_a], 4);
        assert_eq!(ordered, vec![v6_a, v4_a, v6_b]);
        let ordered = interleave_families(vec![v6_local, v4_local], 4);
        assert_eq!(ordered, vec![v4_local, v6_local]);
    }

    #[test]
    fn only_a_wildcard_ipv6_socket_reaches_both_families() {
        let v4: SocketAddr = "192.0.2.1:1".parse().unwrap();
        let v6: SocketAddr = "[2001:db8::1]:1".parse().unwrap();
        let reach = |local: &str| reachable_from(local.parse().unwrap(), vec![v4, v6]);
        assert_eq!(reach("0.0.0.0"), vec![v4]);
        assert_eq!(reach("::1"), vec![v6]);
        assert_eq!(reach("::"), vec![v4, v6]);
        let mapped = address_for("::".parse().unwrap(), v4);
        assert_eq!(mapped, "[::ffff:192.0.2.1]:1".parse().unwrap());
        assert_eq!(address_for("0.0.0.0".parse().unwrap(), v4), v4);
    }
}
