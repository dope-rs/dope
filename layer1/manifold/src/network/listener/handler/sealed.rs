use dope_core::io::socket;
use std::net::SocketAddr;

pub trait Sealed<F> {}

impl Sealed<()> for () {}
impl Sealed<()> for SocketAddr {}
impl Sealed<()> for socket::Unix {}
impl Sealed<socket::Unix> for () {}
impl Sealed<socket::Unix> for socket::Unix {}
impl Sealed<socket::Inet> for () {}
impl Sealed<socket::Inet> for SocketAddr {}
