use dope::manifold::network::wire;
use dope::manifold::network::wire::receive::Chunk;
use o3::buffer::resident;
use o3::buffer::storage::provided;
use o3::buffer::write::consume;
use std::marker;
use std::ops;
/// A retained cursor that exclusively borrows its `Io` until it is dropped.
#[must_use = "dropping a read lease discards unread bytes and returns receive credit"]
pub struct Lease<
    'io,
    'w,
    'd: 'w,
    W: wire::Spec + 'w,
    A: provided::raw::Bill + 'w = provided::raw::Open,
> {
    cursor: Chunk<'w, 'd, W, A>,
    _io: marker::PhantomData<&'io mut ()>,
}

impl<'io, 'w, 'd, W: wire::Spec + 'w> Lease<'io, 'w, 'd, W> {
    pub(crate) fn new(cursor: Chunk<'w, 'd, W, provided::raw::Open>) -> Self {
        Self {
            cursor,
            _io: marker::PhantomData,
        }
    }

    pub fn bill<P: resident::Payer + 'w>(self) -> Lease<'io, 'w, 'd, W, provided::raw::Paid<P>> {
        Lease {
            cursor: self.cursor.bill(),
            _io: self._io,
        }
    }
}

impl<'w, 'd, W: wire::Spec + 'w, A: provided::raw::Bill + 'w> ops::Deref
    for Lease<'_, 'w, 'd, W, A>
{
    type Target = Chunk<'w, 'd, W, A>;

    fn deref(&self) -> &Self::Target {
        &self.cursor
    }
}

impl<'w, 'd, W: wire::Spec + 'w, A: provided::raw::Bill + 'w> consume::Consume
    for Lease<'_, 'w, 'd, W, A>
where
    Chunk<'w, 'd, W, A>: consume::Consume,
{
    fn remaining(&self) -> usize {
        self.cursor.remaining()
    }

    fn try_consume(&mut self, amount: usize) -> Result<(), consume::Error> {
        self.cursor.try_consume(amount)
    }

    fn consume_max(&mut self, max: usize) -> usize {
        self.cursor.consume_max(max)
    }
}
