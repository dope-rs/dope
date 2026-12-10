use std::net;

pub trait Sealed {}

impl Sealed for net::SocketAddr {}
