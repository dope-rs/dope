use crate::ring::Ring;
use dope_sys::{
    engine::admit::Issued, io::reactor::complete, memory::buffer, ring::cqe::flags::Buffer,
};
use o3::{buffer::storage::provided::native, depot};

impl<T: complete::Token, L: buffer::Receive> buffer::Release for Ring<T, L> {
    fn release(issued: Issued<&mut Self, (), Buffer>) {
        let (ring, (), bid) = issued.into_parts();
        native::raw::Pool::recycle(unsafe {
            depot::raw::Proof::vacant(&mut ring.state.recv.pool, bid.0)
        });
    }
}
