use std::mem;

use crate::{Pooled, error, state::buffers};

/// The admitted receive loan is either still exclusive or has been published
/// once as the authenticated prefix retained by this read operation.
pub(super) enum Staged<'d> {
    Ready(buffers::Reserve<'d>),
    Retained(Pooled<'d>),
    Released,
}

impl Staged<'_> {
    pub(super) fn copy(&mut self, plain: &[u8]) -> Result<(), error::Error> {
        let recv = match mem::replace(self, Self::Released) {
            Self::Ready(recv) => recv,
            state => {
                *self = state;
                return Err(error::Error::InvalidBufferProgress);
            }
        };
        *self = Self::Retained(recv.copy(plain)?);
        Ok(())
    }
}
