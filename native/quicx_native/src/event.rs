use super::*;
use rustler::{NewBinary, NifStruct};
#[derive(NifStruct)]
#[module = "Quicx.Endpoint"]
struct Listener {
    resource: Handle,
}
#[derive(NifStruct)]
#[module = "Quicx.Connection"]
struct Session {
    resource: Handle,
}

#[derive(NifStruct)]
#[module = "Quicx.Stream"]
struct Channel {
    resource: Handle,
    id: u64,
    direction: Atom,
    initiator: Atom,
}

#[derive(NifStruct)]
#[module = "Quicx.SessionStore"]
pub struct SessionStoreTerm {
    pub resource: ResourceArc<tls::SessionStore>,
}

const MAX_CLOSE_REASON_BYTES: usize = 1024;

pub enum CloseInfo {
    Open,
    PeerClosed(u64, Vec<u8>),
    Closed,
    Timeout,
    Tls(Atom),
    Transport,
}

/// QUIC carries TLS alerts as transport error codes 0x0100 to 0x01ff.
fn alert(code: quinn::TransportErrorCode) -> Option<Atom> {
    let alert = u64::from(code).checked_sub(0x0100).filter(|n| *n <= 0xff)?;
    Some(match alert {
        10 => unexpected_message(),
        20 => bad_record_mac(),
        22 => record_overflow(),
        40 => handshake_failure(),
        42 => bad_certificate(),
        43 => unsupported_certificate(),
        44 => certificate_revoked(),
        45 => certificate_expired(),
        46 => certificate_unknown(),
        47 => illegal_parameter(),
        48 => unknown_ca(),
        49 => access_denied(),
        50 => decode_error(),
        51 => decrypt_error(),
        70 => protocol_version(),
        71 => insufficient_security(),
        80 => internal_error(),
        90 => user_canceled(),
        109 => missing_extension(),
        110 => unsupported_extension(),
        112 => unrecognized_name(),
        113 => bad_certificate_status_response(),
        115 => unknown_psk_identity(),
        116 => certificate_required(),
        120 => no_application_protocol(),
        _ => unknown_alert(),
    })
}

impl From<quinn::ConnectionError> for CloseInfo {
    fn from(e: quinn::ConnectionError) -> Self {
        use quinn::ConnectionError::*;
        match e {
            ApplicationClosed(c) => {
                let len = c.reason.len().min(MAX_CLOSE_REASON_BYTES);
                Self::PeerClosed(c.error_code.into_inner(), c.reason[..len].to_vec())
            }
            ConnectionClosed(c) => alert(c.error_code).map_or(Self::Transport, Self::Tls),
            TransportError(e) => alert(e.code).map_or(Self::Transport, Self::Tls),
            TimedOut => Self::Timeout,
            LocallyClosed => Self::Closed,
            _ => Self::Transport,
        }
    }
}

pub enum Value {
    Size(usize),
    Bool(bool),
    Stats(stats::Stats),
    ListenerStats(stats::ListenerStats),
    Eof,
    Ok,
    Handle(Handle),
    HandleFlag(Handle, bool),
    Addr(std::net::SocketAddr),
    Bytes(bytes::Bytes),
    OptBytes(Option<Vec<u8>>),
    BytesList(Vec<Vec<u8>>),
    CloseInfo(CloseInfo),
}
pub enum Failure {
    Partial(usize, Box<Failure>),
    Reason(Atom),
    Tls(Atom),
    Code(Atom, u64),
}
impl From<Atom> for Failure {
    fn from(a: Atom) -> Self {
        Self::Reason(a)
    }
}
impl From<quinn::ConnectionError> for Failure {
    fn from(e: quinn::ConnectionError) -> Self {
        use quinn::ConnectionError::*;
        match e {
            ApplicationClosed(c) => Self::Code(peer_closed(), c.error_code.into_inner()),
            TimedOut => timeout().into(),
            LocallyClosed => closed().into(),
            _ => transport().into(),
        }
    }
}
pub type Outcome = Result<Value, Failure>;
pub fn binary<'a>(e: Env<'a>, bytes: &[u8]) -> Term<'a> {
    let mut b = NewBinary::new(e, bytes.len());
    b.as_mut_slice().copy_from_slice(bytes);
    b.into()
}
fn reason<'a>(e: Env<'a>, f: &Failure) -> Term<'a> {
    match f {
        Failure::Reason(a) => a.encode(e),
        Failure::Tls(detail) => (tls(), *detail).encode(e),
        Failure::Code(a, n) => (*a, *n).encode(e),
        Failure::Partial(n, f) => (partial(), *n, reason(e, f)).encode(e),
    }
}
pub fn close_info<'a>(e: Env<'a>, info: &CloseInfo) -> Term<'a> {
    match info {
        CloseInfo::Open => rustler::types::atom::nil().encode(e),
        CloseInfo::PeerClosed(code, bytes) => (peer_closed(), *code, binary(e, bytes)).encode(e),
        CloseInfo::Closed => closed().encode(e),
        CloseInfo::Timeout => timeout().encode(e),
        CloseInfo::Tls(detail) => (tls(), *detail).encode(e),
        CloseInfo::Transport => transport().encode(e),
    }
}
pub fn handle_term<'a>(e: Env<'a>, h: &Handle) -> Term<'a> {
    match h.kind.as_ref() {
        Kind::Channel(s) => Channel {
            resource: h.clone(),
            id: s.id.into(),
            direction: if s.id.dir() == quinn::Dir::Bi {
                bidi()
            } else {
                uni()
            },
            initiator: if s.id.initiator() == quinn::Side::Client {
                client()
            } else {
                server()
            },
        }
        .encode(e),
        Kind::Listener(..) | Kind::Client(_) => Listener {
            resource: h.clone(),
        }
        .encode(e),
        Kind::Session(..) => Session {
            resource: h.clone(),
        }
        .encode(e),
    }
}
pub fn encode<'a>(e: Env<'a>, result: &Outcome) -> Term<'a> {
    let value = match result {
        Err(f) => return (error(), reason(e, f)).encode(e),
        Ok(Value::Size(n)) => n.encode(e),
        Ok(Value::Bool(b)) => b.encode(e),
        Ok(Value::Stats(s)) => s.encode(e),
        Ok(Value::ListenerStats(s)) => s.encode(e),
        Ok(Value::Eof) => return eof().encode(e),
        Ok(Value::Ok) => return ok().encode(e),
        Ok(Value::Addr(addr)) => (addr.ip().to_string(), addr.port()).encode(e),
        Ok(Value::Bytes(b)) => binary(e, b),
        Ok(Value::OptBytes(Some(b))) => binary(e, b),
        Ok(Value::OptBytes(None)) => rustler::types::atom::nil().encode(e),
        Ok(Value::BytesList(list)) => {
            let terms: Vec<Term<'a>> = list.iter().map(|b| binary(e, b)).collect();
            terms.encode(e)
        }
        Ok(Value::CloseInfo(info)) => close_info(e, info),
        Ok(Value::Handle(h)) => handle_term(e, h),
        Ok(Value::HandleFlag(h, flag)) => return (ok(), handle_term(e, h), *flag).encode(e),
    };
    (ok(), value).encode(e)
}
