use o3::{
    alloc::{self, BoxSliceExt as _},
    buffer::storage::NonEmpty,
};
use std::net::SocketAddr;

pub(crate) struct Token(Vec<u8>);

impl Token {
    pub(crate) fn try_store(
        slot: &mut Option<(Self, SocketAddr)>,
        value: &NonEmpty<&[u8]>,
        address: SocketAddr,
    ) -> Result<(), alloc::Exhausted> {
        if let Some((old, peer)) = slot
            && old.0.capacity() >= value.len().get()
        {
            old.0.clear();
            old.0.extend_from_slice(value.as_ref());
            *peer = address;
            return Ok(());
        }
        let wire = Box::<[u8]>::try_copy(value.as_ref())?.into_vec();
        *slot = Some((Self(wire), address));
        Ok(())
    }

    pub(crate) fn into_wire(self) -> Vec<u8> {
        self.0
    }
}
