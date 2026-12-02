use dope_manifold::network::wire::send;
use o3::{base::marker::ThreadBound, buffer::storage::inline};

#[derive(Default)]
pub struct Buffer<const CAP: usize>(pub inline::Bytes<CAP, u16>, pub ThreadBound);

impl<const CAP: usize> send::Store for Buffer<CAP> {
    fn as_slice(&self) -> &[u8] {
        self.0.as_ref()
    }

    fn release(_: o3::mem::slot::Occupied<'_, Self>) -> send::Availability {
        send::Availability::Unchanged
    }
}
