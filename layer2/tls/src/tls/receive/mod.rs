use dope::core::driver::route;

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
