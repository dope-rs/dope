use dope_sys::{engine::admit::Issued, memory::buffer, ring::cqe::flags::Buffer};

use crate::reactor::ring;

impl<T, L: buffer::Receive> buffer::Release for ring::Ready<T, L> {
    fn release(issued: Issued<&mut Self, (), Buffer>) {
        let (ring, (), bid) = issued.into_parts();
        ring.owner.storage_mut().defer(bid);
    }
}
