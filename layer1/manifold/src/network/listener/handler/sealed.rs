use dope_core::io::socket;
use std::net::IpAddr;

pub trait Sealed<F> {}

impl Sealed<()> for () {}
impl Sealed<()> for IpAddr {}
impl Sealed<socket::Unix> for () {}
impl Sealed<socket::Inet> for () {}
impl Sealed<socket::Inet> for IpAddr {}
