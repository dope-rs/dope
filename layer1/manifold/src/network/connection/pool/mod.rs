use crate::network::wire;
use dope_core::driver::{
    retained::flight,
    route::{Identity, lease},
};
use dope_net::link::egress::data;

use self::{change::raw::Resident, recv::input};
use super::egress::{self, reserve::demand};

pub mod change;
mod key;
pub mod outbound;
pub mod pending;
pub mod raw;
pub mod recv;
pub mod send;
pub use key::Key;
pub(crate) use key::Keyspace;

pub(crate) struct Connections<
    'w,
    'd: 'w,
    ID: Identity + 'w,
    W: wire::Spec + 'w + 'd,
    S,
    M: input::Mode<W>,
    B: data::raw::Payload<'d>,
    K: Copy,
    const IOV: usize,
    D: demand::Mode,
    O,
    C = (),
> {
    pub(crate) keys: lease::Owner<'d, ID, Keyspace<'d, ID>>,
    pub(crate) flights: flight::Slots<'d, ID>,
    pub(crate) slab: Resident<'w, 'd, ID, W, S, M, C>,
    pub(crate) egress: egress::Storage<'d, ID, B, K, IOV, D, O>,
    pub(crate) runtime: W::Runtime<'w, 'd, ID>,
    pub(crate) pending: pending::Queue<'d, ID>,
}

impl<'w, 'd: 'w, ID, W, S, M, B, K, const IOV: usize, D, O, C> Drop
    for Connections<'w, 'd, ID, W, S, M, B, K, IOV, D, O, C>
where
    ID: Identity + 'w,
    W: wire::Spec + 'w + 'd,
    M: input::Mode<W>,
    B: data::raw::Payload<'d>,
    K: Copy,
    D: demand::Mode,
{
    fn drop(&mut self) {
        self.keys.advance_to(self.slab.next_generation());
    }
}
