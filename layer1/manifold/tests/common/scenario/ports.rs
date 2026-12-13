use std::net::SocketAddr;

use dope_manifold::client::attempt::StreamTarget;
use dope_net::tcp;
pub struct Loopback(pub(crate) u16);
impl Loopback {
    pub fn addr(self) -> SocketAddr {
        SocketAddr::from(([127, 0, 0, 1], self.0))
    }
    pub fn target(self) -> StreamTarget<tcp::Tcp> {
        StreamTarget::new(&self.addr(), Default::default())
    }
}
