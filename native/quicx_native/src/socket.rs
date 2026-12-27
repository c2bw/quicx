//! UDP sockets with buffers large enough for bursts.
use super::*;
use quinn::{EndpointConfig, ServerConfig, TokioRuntime};
use socket2::{Domain, Protocol, Socket, Type};
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr, UdpSocket};

#[derive(Clone, Copy)]
pub struct Buffers {
    pub recv: usize,
    pub send: usize,
}

pub fn bind(addr: SocketAddr, buffers: Buffers) -> std::io::Result<UdpSocket> {
    let socket = Socket::new(Domain::for_address(addr), Type::DGRAM, Some(Protocol::UDP))?;
    if addr.is_ipv6() && addr.ip().is_unspecified() {
        // Some systems default to IPv6 only.
        let _ = socket.set_only_v6(false);
    }
    // Systems cap or reject sizes above their own limit. A smaller buffer is
    // slower, not wrong.
    let _ = socket.set_recv_buffer_size(buffers.recv);
    let _ = socket.set_send_buffer_size(buffers.send);
    socket.bind(&addr.into())?;
    Ok(socket.into())
}

pub fn endpoint(
    server: Option<ServerConfig>,
    addr: SocketAddr,
    buffers: Buffers,
) -> Result<Endpoint, Atom> {
    bind(addr, buffers)
        .and_then(|socket| {
            let config = EndpointConfig::default();
            Endpoint::new(config, server, socket, Arc::new(TokioRuntime))
        })
        .map_err(|_| super::bind())
}

/// A socket for one connection to `peer`.
pub fn client(peer: SocketAddr, buffers: Buffers) -> Result<Endpoint, Atom> {
    let ip: IpAddr = if peer.is_ipv4() {
        Ipv4Addr::UNSPECIFIED.into()
    } else {
        Ipv6Addr::UNSPECIFIED.into()
    };
    endpoint(None, SocketAddr::new(ip, 0), buffers)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn buffer_sizes_reach_the_socket() {
        let size = |recv| {
            let buffers = Buffers { recv, send: 65_536 };
            let socket = bind("127.0.0.1:0".parse().unwrap(), buffers).unwrap();
            Socket::from(socket).recv_buffer_size().unwrap()
        };
        assert!(size(32_768) < size(131_072));
    }
}
