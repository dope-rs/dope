use rustls::{client, server, unbuffered};
use std::ops;

/// an unbuffered connection of rustls
pub trait Conn: ops::Deref<Target = unbuffered::UnbufferedConnectionCommon<Self::Data>> {
    type Data;

    fn step<'c, 'i>(
        &'c mut self,
        bytes: &'i mut [u8],
    ) -> unbuffered::UnbufferedStatus<'c, 'i, Self::Data>;
}

impl Conn for server::UnbufferedServerConnection {
    type Data = server::ServerConnectionData;

    fn step<'c, 'i>(
        &'c mut self,
        bytes: &'i mut [u8],
    ) -> unbuffered::UnbufferedStatus<'c, 'i, Self::Data> {
        self.process_tls_records(bytes)
    }
}

impl Conn for client::UnbufferedClientConnection {
    type Data = client::ClientConnectionData;

    fn step<'c, 'i>(
        &'c mut self,
        bytes: &'i mut [u8],
    ) -> unbuffered::UnbufferedStatus<'c, 'i, Self::Data> {
        self.process_tls_records(bytes)
    }
}
