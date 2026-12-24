use crate::worker;
use dope::queue;
use std::{marker, mem};

/// lane of accepts and connects
pub struct Gate<N>(marker::PhantomData<N>);

/// accepts and connects under way; `sent`: row and door of an accept, lane of a connect
pub(crate) struct Gates<'d, N> {
    pub(crate) lane: queue::Lane<'d, Gate<N>, queue::Peer>,
    pub(crate) blank: Vec<queue::Loan<'d, Gate<N>, queue::Peer>>,
    pub(crate) sent: Vec<(u32, u8)>,
}

impl<'d, N: worker::Nat> Gates<'d, N> {
    pub(crate) fn new(
        (lease, peers): (
            queue::Lease<'d, Gate<N>>,
            &'d mut [mem::MaybeUninit<queue::Peer>],
        ),
    ) -> Self {
        use std::iter::repeat;
        let depth = peers.len();
        let (lane, loans) = lease.lane(peers, repeat(queue::Peer::BLANK));
        let mut blank = Vec::with_capacity(depth);
        blank.extend(loans);
        blank.reverse();
        Self {
            lane,
            blank,
            sent: vec![(0, 0); depth],
        }
    }
}

impl<N: worker::Nat> queue::Field for Gate<N> {
    const ID: u8 = {
        assert!(N::N < 126);
        128 + N::N
    };
}
