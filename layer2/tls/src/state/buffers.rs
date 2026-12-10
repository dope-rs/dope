use crate::{Pooled, error};
use dope::net;
use o3::buffer::{pool, pool::owners};

#[repr(transparent)]
pub(crate) struct Reserve<'d>(pub(crate) pool::Span<owners::Plain, pool::Borrowed<'d>>);

impl<'d> Reserve<'d> {
    pub(super) fn copy(mut self, plain: &[u8]) -> Result<Pooled<'d>, error::Error> {
        self.0
            .try_append(plain)
            .map_err(|cause| error::Error::Consume {
                buffer: net::BufferKind::Receive,
                cause,
            })?
            .commit();
        Ok(self.0.freeze())
    }
}
