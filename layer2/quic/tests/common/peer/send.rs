//! Admission and discard receipts retain the original write operation at the commit boundary.

use dope_quic::conn::Connection;
use dope_quic::conn::stream;
use dope_quic::errors::Code;
use dope_quic::stream::{Recv, send};

pub struct Send<'conn, const DOMAIN: u8, B: Recv> {
    conn: &'conn mut Connection<'static, DOMAIN, B>,
}

impl<'conn, const DOMAIN: u8, B: Recv> Send<'conn, DOMAIN, B> {
    pub(super) fn new(conn: &'conn mut Connection<'static, DOMAIN, B>) -> Self {
        Self { conn }
    }

    pub fn open_bidi(&mut self) -> Result<super::BidiId, stream::Error> {
        self.conn.with_scope(|mut scope| {
            let mut streams = scope.streams();
            streams.send().open_bidi().map(|id| super::BidiId(id.id()))
        })
    }

    pub fn open_uni(&mut self) -> Result<super::SendId, stream::Error> {
        self.conn.with_scope(|mut scope| {
            let mut streams = scope.streams();
            streams.send().open_uni().map(|id| super::SendId(id.id()))
        })
    }

    pub fn send(&mut self, id: impl Into<super::SendId>, data: &[u8]) -> Result<(), stream::Error> {
        let id = id.into().id();
        self.conn.with_scope(|mut scope| {
            let mut streams = scope.streams();
            let stream = streams.view().resolve_send(id)?;
            streams.send().send(stream, data)
        })
    }

    pub fn try_send<W: send::raw::Batch<'static>>(
        &mut self,
        id: impl Into<super::SendId>,
        owner: W,
    ) -> stream::SendOutcome<W> {
        let id = id.into().id();
        self.conn.with_scope(|mut scope| {
            let mut streams = scope.streams();
            let stream = match streams.view().resolve_send(id) {
                Ok(stream) => stream,
                Err(error) => return stream::SendOutcome::Failed { owner, error },
            };
            streams.send().try_send(stream, owner)
        })
    }

    pub fn finish(&mut self, id: impl Into<super::SendId>) -> Result<(), stream::Error> {
        let id = id.into().id();
        self.conn.with_scope(|mut scope| {
            let mut streams = scope.streams();
            let stream = streams.view().resolve_send(id)?;
            streams.send().finish(stream)
        })
    }

    pub fn reset(&mut self, id: impl Into<super::SendId>, code: Code) -> Result<(), stream::Error> {
        let id = id.into().id();
        self.conn.with_scope(|mut scope| {
            let mut streams = scope.streams();
            let stream = streams.view().resolve_send(id)?;
            streams.send().reset(stream, code)
        })
    }
}
