use crate::conn::{self, seat};
use dope::queue;

mod bed;
mod land;
mod lane;
mod rx;
mod tx;
mod wire;

pub(crate) use bed::Bed;
pub(crate) use land::Land;
pub(crate) use lane::Lane;
pub(crate) use rx::Rx;
pub(crate) use tx::Tx;
pub(crate) use wire::Wire;

pub(crate) type Cargo<'d, N, L> = queue::Cargo<'d, conn::At<N>, seat::Out<L>>;
