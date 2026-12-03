use std::mem::ManuallyDrop;

use crate::network::{
    connection::{
        egress::{self, reserve::demand},
        slot::types,
    },
    wire,
};
use dope_core::driver::{
    retained::flight,
    route::{Identity, lease},
};
use dope_net::link::egress::data;

use crate::network::connection::pool::recv::{input, storage::tail};

pub mod change;
mod key;
pub mod outbound;
pub mod pending;
pub mod raw;
pub mod recv;
pub mod send;
pub use key::Key;
pub(crate) use key::Keyspace;

type Resident<'w, 'd, ID, W, S, M, C = ()> = tail::Table<
    ManuallyDrop<types::Connection<'w, 'd, ID, W, S>>,
    ID,
    input::Tail<'w, 'd, W, M>,
    recv::State<'d, input::Ingress<W, M>, C>,
>;

type Admission<'w, 'd, ID, W, S, M, B, K, const IOV: usize, D, O, C = ()> = (
    change::raw::Prepared<'w, 'd, ID, W, S, M, B, K, IOV, D, O, (), C>,
    flight::Need<ID>,
);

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

impl<'w, 'd: 'w, ID, W, S, M, B, K, const IOV: usize, D, O, C>
    Connections<'w, 'd, ID, W, S, M, B, K, IOV, D, O, C>
where
    ID: Identity + 'w,
    W: wire::Spec + 'w + 'd,
    M: input::Mode<W>,
    B: data::raw::Payload<'d>,
    K: Copy,
    D: demand::Mode,
{
    pub(crate) fn pending_empty(&self) -> bool {
        self.pending.is_empty()
            && !(self.pending.has_waiting() && W::has_send_capacity(&self.runtime))
    }
}
