use std::mem;

use crate::{Pooled, Span, error};
use dope::net;

/// The admitted receive loan is either still exclusive or has been published
/// once as the authenticated prefix retained by this read operation.
pub(super) enum Staged<'d> {
    Ready(Span<'d>),
    Retained(Pooled<'d>),
    Released,
}

impl Staged<'_> {
    pub(super) fn copy(&mut self, plain: &[u8]) -> Result<(), error::Error> {
        let mut recv = match mem::replace(self, Self::Released) {
            Self::Ready(recv) => recv,
            state => {
                *self = state;
                return Err(error::Error::InvalidBufferProgress);
            }
        };
        recv.try_append(plain)
            .map_err(|cause| error::Error::Consume {
                buffer: net::BufferKind::Receive,
                cause,
            })?
            .commit();
        *self = Self::Retained(recv.freeze());
        Ok(())
    }
}
