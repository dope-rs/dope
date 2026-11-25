use crate::stream::release;

use crate::runtime::brand;

use o3::buffer::{self, resident::Shared};

use crate::conn;
use crate::conn::stream::{Error, SendOutcome, abandon, id, resident, state::transmit};
use crate::stream::{self, send};
use crate::wire::stream::Direction;
use send::admit;
use std::mem;

/// Scoped send operations.
#[repr(transparent)]
pub struct Writer<
    'access,
    'conn,
    const DOMAIN: u8,
    B: stream::Recv = Vec<u8>,
    const RECONCILE: bool = false,
    D: buffer::raw::Segment = Shared<'conn>,
> {
    connection: &'access mut conn::Machine<DOMAIN, B, D>,
    brand: brand::Token<'conn>,
}

impl<const DOMAIN: u8, B: stream::Recv, const RECONCILE: bool, D: buffer::raw::Segment>
    Writer<'_, '_, DOMAIN, B, RECONCILE, D>
{
    fn kernel(&mut self) -> transmit::Writer<'_, DOMAIN, B, D> {
        transmit::Writer::new(self.connection)
    }

    fn track(&mut self) {
        self.connection.record::<RECONCILE>(conn::Effects::STREAMS);
    }
}

impl<'access, 'conn, const DOMAIN: u8, B: stream::Recv, const RECONCILE: bool, D: buffer::raw::Segment>
    Writer<'access, 'conn, DOMAIN, B, RECONCILE, D>
{
    pub(super) fn new<'loan>(
        conn: &'loan mut conn::Machine<DOMAIN, B, D>,
        brand: brand::Token<'conn>,
    ) -> Writer<'loan, 'conn, DOMAIN, B, RECONCILE, D> {
        Writer {
            connection: conn,
            brand,
        }
    }

    #[doc(hidden)]
    pub fn open_handle(&mut self, dir: Direction) -> Result<resident::Handle<'conn>, Error> {
        let result = self.kernel().open(dir).map(resident::Handle::new);
        if result.is_ok() {
            self.track();
        }
        result
    }

    pub fn open_bidi(&mut self) -> Result<id::Bidi<'conn>, Error> {
        let brand = self.brand;
        self.open_handle(Direction::Bidi)
            .map(|handle| id::Bidi::new(brand, handle.id()))
    }

    pub fn open_uni(&mut self) -> Result<id::Send<'conn>, Error> {
        let brand = self.brand;
        self.open_handle(Direction::Uni)
            .map(|handle| id::Send::new(brand, handle.id()))
    }

    pub fn send(&mut self, stream: id::Send<'conn>, data: &[u8]) -> Result<(), Error> {
        let result = self.kernel().send(stream.id(), data);
        if result.is_ok() {
            self.track();
        }
        result
    }

    pub fn try_buffer(
        &mut self,
        stream: id::Send<'conn>,
        data: send::Buffer<D>,
    ) -> SendOutcome<send::Buffer<D>> {
        self.try_batch(stream, data)
    }

    pub fn try_parts(
        &mut self,
        stream: id::Send<'conn>,
        parts: send::Parts<D>,
    ) -> SendOutcome<send::Parts<D>> {
        self.try_batch(stream, parts)
    }

    fn try_batch<W: send::raw::Batch<D>>(
        &mut self,
        stream: id::Send<'conn>,
        owner: W,
    ) -> SendOutcome<W> {
        match self.kernel().try_admit::<_, _, RECONCILE>(stream.id(), owner) {
            admit::Outcome::Admitted(admitted) => {
                admitted.into_parts().commit();
                SendOutcome::Accepted
            }
            admit::Outcome::Discarded(discarded) => {
                discarded.commit();
                SendOutcome::Accepted
            }
            admit::Outcome::Blocked { owner } => SendOutcome::Blocked(owner),
            admit::Outcome::Failed { owner, error } => SendOutcome::Failed { owner, error },
        }
    }

    pub fn try_admit<W: send::raw::Batch<D>>(
        self,
        stream: id::Send<'conn>,
        owner: W,
    ) -> admit::Outcome<'access, D, W, Error, RECONCILE> {
        transmit::Writer::new(self.connection).try_admit::<_, _, RECONCILE>(stream.id(), owner)
    }

    pub fn finish(&mut self, stream: id::Send<'conn>) -> Result<(), Error> {
        let result = self.kernel().finish(stream.id());
        if result.is_ok() {
            self.track();
        }
        result
    }

    pub fn reset(
        &mut self,
        stream: id::Send<'conn>,
        code: crate::errors::Code,
    ) -> Result<(), Error> {
        self.reset_with(stream, code, &mut release::Ignore)
    }

    pub fn reset_with<E: release::Sink>(
        &mut self,
        stream: id::Send<'conn>,
        code: crate::errors::Code,
        sink: &mut E,
    ) -> Result<(), Error> {
        let result = self.kernel().reset(stream.id(), code, sink);
        if result.is_ok() {
            self.track();
        }
        result
    }

    /// Applies peer abandonment reported by the application protocol.
    ///
    /// Peer bidirectional streams may be admitted before their first transport
    /// frame, within the advertised stream limit. Locally initiated streams
    /// must already be open. Success closes the send half and queues the same
    /// reset and `Stopped` event as a received STOP_SENDING. Retired send halves are
    /// unchanged; admission failures preserve streams and retained owners.
    pub fn abandon_with<E: release::Sink>(
        &mut self,
        stream: id::Send<'conn>,
        code: crate::errors::Code,
        sink: &mut E,
    ) -> Result<(), abandon::Error> {
        let result = self.kernel().abandon_with(stream.id(), code, sink);
        if result.is_ok() {
            self.track();
        }
        result
    }
}

const _: () = {
    assert!(
        mem::size_of::<Writer<'static, 'static, 0>>()
            == mem::size_of::<&mut conn::Machine<0, Vec<u8>, Shared<'_>>>()
    );
};
