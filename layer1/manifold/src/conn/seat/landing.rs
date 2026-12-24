use crate::conn::seat;
use dope::queue;
use dope_sys::ring;

/// a completed send of a copy or body
pub struct Landing<'d, N, F, L> {
    pub(super) cargo: queue::Loan<'d, N, queue::Cargo<'d, F, seat::Out<L>>>,
    pub(super) sent: Result<u32, ring::Transfer>,
}
