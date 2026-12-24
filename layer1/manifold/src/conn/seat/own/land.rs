use crate::conn::{self, seat};
use dope::queue;
use dope_sys::{kernel, ring};

pub enum Land<'d, N, L> {
    Read(
        queue::Half<'d, conn::At<N>, queue::Recv>,
        Result<u32, ring::Transfer>,
    ),
    Sent(
        queue::Half<'d, conn::At<N>, queue::Send>,
        Result<u32, ring::Transfer>,
    ),
    Haul(seat::Landing<'d, conn::Slow<N>, conn::At<N>, L>),
    Shut(Result<(), kernel::Error>),
    Left(Result<u32, kernel::Error>),
}
