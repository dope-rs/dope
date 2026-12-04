use dope::core::driver::route;
use dope::manifold::network::wire::{
    receive::{self, reserve},
    send,
};
use o3::buffer::bytes;
use o3::buffer::{pool, pool::owners, storage};
use reserve::{Resource, Resources as _};
use std::num;

use crate::{
    state::buffers,
    tls::{self, Buffered, endpoint, roles},
};

#[doc(hidden)]
pub mod stream;
#[doc(hidden)]
pub mod waiters;

pub struct Batch<'a> {
    pub(super) owned:
        Option<storage::Shared<Option<owners::Edge<owners::Plain, pool::Borrowed<'a>>>>>,
    pub(super) plain: Option<&'a [u8]>,
}

/// Holds the admitted receive slot and any handshake output loan through processing.
pub struct Transaction<'a, 'w, 'd, R: roles::Protocol + 'w, ID: route::Identity + 'w>
where
    'd: 'w,
{
    pub(super) wire: &'a mut tls::Connection<'w, R, ID>,
    pub(super) send: Option<Buffered<'a, 'w>>,
    pub(super) run: &'a mut endpoint::Runtime<'w, 'd, R, ID>,
    pub(super) recv: buffers::Reserve<'w>,
}

pub(in crate::tls) fn release<'w, 'd: 'w, R: roles::Protocol + 'w, ID: route::Identity + 'w>(
    send: Option<Buffered<'_, 'w>>,
    run: &mut endpoint::Runtime<'w, 'd, R, ID>,
    released: bool,
) {
    if released {
        run.waiters.wake(Resource::Recv);
    }
    if let Some(send) = send {
        let (owner, cursor) = send.into_parts();
        if owner.restore(cursor) == send::Availability::Released {
            run.waiters.wake(Resource::Send);
        }
    }
}

impl<'w, 'd, R: roles::Protocol + 'w, ID: route::Identity + 'w> Transaction<'_, 'w, 'd, R, ID>
where
    'd: 'w,
{
    pub fn complete(self) {
        drop(self.recv);
        release(self.send, self.run, true);
    }
}
impl<'a> Iterator for Batch<'a> {
    type Item =
        bytes::Source<'a, storage::Shared<Option<owners::Edge<owners::Plain, pool::Borrowed<'a>>>>>;

    fn next(&mut self) -> Option<Self::Item> {
        if let Some(owned) = self.owned.take() {
            return Some(bytes::Source::Owned(owned));
        }
        let plain = self.plain.take()?;
        Some(bytes::Source::Borrowed(plain))
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        let len = self.len();
        (len, Some(len))
    }
}

impl ExactSizeIterator for Batch<'_> {
    fn len(&self) -> usize {
        usize::from(self.owned.is_some()) + usize::from(self.plain.is_some())
    }
}

// SAFETY: next takes each of the two optional owners once; len counts those
// same owners, and every yielded slice retains its authenticated lifetime.
unsafe impl receive::raw::Batch for Batch<'_> {
    const MAX_ITEMS: num::NonZero<usize> = num::NonZero::<usize>::MIN.saturating_add(1);
}
