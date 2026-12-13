use dope::core::driver::route;
use dope::manifold::network::wire::{
    receive::reserve::{Resource, Resources as _},
    send,
};

use crate::{
    state::buffers,
    tls::{self, Buffered, endpoint, roles},
};

#[doc(hidden)]
pub mod waiters;

/// Holds the admitted receive slot and any handshake output loan through processing.
pub struct Transaction<'a, 'w, 'd, R: roles::Protocol + 'w, ID: route::Identity + 'w, P>
where
    'd: 'w,
{
    pub(super) wire: &'a mut tls::Connection<'w, R, ID>,
    pub(super) send: Option<Buffered<'a, 'w>>,
    pub(super) run: &'a mut endpoint::Runtime<'w, 'd, R, ID, P>,
    pub(super) recv: buffers::Reserve<'w>,
}

pub(in crate::tls) fn release<'w, 'd: 'w, R: roles::Protocol + 'w, ID: route::Identity + 'w, P>(
    send: Option<Buffered<'_, 'w>>,
    run: &mut endpoint::Runtime<'w, 'd, R, ID, P>,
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

impl<'w, R: roles::Protocol + 'w, ID: route::Identity + 'w, P> Transaction<'_, 'w, '_, R, ID, P> {
    pub fn complete(self) {
        drop(self.recv);
        release(self.send, self.run, true);
    }
}
