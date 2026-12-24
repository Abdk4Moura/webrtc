//! A census of the UDP sockets this crate binds for its users (ICE host,
//! server-reflexive and relay candidates, `Net::bind` and `Net::dial`).
//!
//! An application that wants to know when such a socket is really closed
//! installs a hook once: each socket then holds the token the hook returns
//! for exactly its life, so the token drops when the last holder of the
//! socket lets go, not when whatever opened it says it is done.

use std::net::SocketAddr;
use std::sync::OnceLock;

use async_trait::async_trait;
use tokio::net::UdpSocket;

use super::Conn;
use crate::error::Result;

/// Called with the local port of each socket bound here; what it returns is
/// held by that socket until it closes.
pub type SocketCensus = fn(u16) -> Box<dyn std::any::Any + Send + Sync>;

static CENSUS: OnceLock<SocketCensus> = OnceLock::new();

/// Install the census hook (once per process; later calls are ignored).
pub fn set_socket_census(hook: SocketCensus) {
    let _ = CENSUS.set(hook);
}

/// `socket` as a `Conn`, holding the census token when a hook is installed.
pub fn counted(socket: UdpSocket) -> std::sync::Arc<dyn Conn + Send + Sync> {
    match CENSUS.get() {
        Some(hook) => {
            let port = socket.local_addr().map(|a| a.port()).unwrap_or(0);
            std::sync::Arc::new(Counted { inner: socket, _token: hook(port) })
        }
        None => std::sync::Arc::new(socket),
    }
}

struct Counted {
    inner: UdpSocket,
    _token: Box<dyn std::any::Any + Send + Sync>,
}

#[async_trait]
impl Conn for Counted {
    async fn connect(&self, addr: SocketAddr) -> Result<()> {
        Conn::connect(&self.inner, addr).await
    }
    async fn recv(&self, buf: &mut [u8]) -> Result<usize> {
        Conn::recv(&self.inner, buf).await
    }
    async fn recv_from(&self, buf: &mut [u8]) -> Result<(usize, SocketAddr)> {
        Conn::recv_from(&self.inner, buf).await
    }
    async fn send(&self, buf: &[u8]) -> Result<usize> {
        Conn::send(&self.inner, buf).await
    }
    async fn send_to(&self, buf: &[u8], target: SocketAddr) -> Result<usize> {
        Conn::send_to(&self.inner, buf, target).await
    }
    fn local_addr(&self) -> Result<SocketAddr> {
        Conn::local_addr(&self.inner)
    }
    fn remote_addr(&self) -> Option<SocketAddr> {
        Conn::remote_addr(&self.inner)
    }
    async fn close(&self) -> Result<()> {
        Conn::close(&self.inner).await
    }
    fn as_any(&self) -> &(dyn std::any::Any + Send + Sync) {
        self.inner.as_any()
    }
}
