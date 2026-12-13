use dope_core::driver::schedule::ready;
use o3::{base::cell::region, depot::arena::linked::row};
use std::task::Poll;

use crate::network::conn::egress::reserve::{Lane, One, demand, error};

pub trait Slots: Copy {
    type Slots<'q, 'd: 'q, T: 'q, K: Copy + 'q, D: demand::Mode + 'q>: row::Reservation<'d, Single = One<'q, 'd, T, K, D>>
        + 'q;

    fn poll<'q, 'd, T, K: Copy, D: demand::Mode>(
        self,
        queue: Lane<'q, 'd, T, K, D>,
        cells: &mut region::Cells<region::Identity<'d>>,
        target: ready::Target<'d>,
    ) -> Poll<Result<Self::Slots<'q, 'd, T, K, D>, error::Full>>;
}
