use crate::conn::seat;
use dope::queue;

mod bed;
mod busy;
mod came;
mod fast;
mod full;
pub(crate) mod go;
mod land;
mod lane;
mod rx;
pub(crate) mod turn;
mod tx;
mod why;

pub(crate) use bed::Bed;
pub(crate) use busy::{Blank, Busy, Left};
pub(crate) use came::Came;
pub(crate) use fast::Fast;
pub(crate) use full::Full;
pub(crate) use land::Land;
pub(crate) use lane::Lane;
pub(crate) use rx::Rx;
pub(crate) use tx::Tx;
pub(crate) use why::{Lands, Late, Rung, Why};

type Place<'a, 'd, P, N, const W: usize> = seat::Place<'a, 'd, P, seat::Windows<'d, P, N, W>>;

/// a copy or the rest of a body being sent
pub(crate) type Cargo<'d, L> = queue::Cargo<'d, queue::Tag<0>, seat::Out<L>>;
