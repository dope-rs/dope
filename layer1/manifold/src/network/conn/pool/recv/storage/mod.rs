use dope_core::driver::route::table::{borrows, entries::occupied};
use dope_core::driver::{
    receive::credit,
    route::{SLOT_MASK, table::conn},
    settings,
};
pub use loan::Loan;
use o3::depot::queue::pool;
pub(in crate::network::conn::pool::recv) use seal::Seal;

use crate::network::conn::{event, pool::recv};
use crate::network::wire::receive::{Chunk, mode::Disabled};
use o3::buffer::storage::provided;

mod loan;
pub mod queue;
pub mod raw;
mod seal;
pub mod tail;

type Stash<'w, 'd, W, P> = Chunk<'w, 'd, W, provided::raw::Paid<P>, Disabled>;

type Selected<'a, 'd, T, ID, S, P, R> = (tail::Slot<'a, T, ID, S>, recv::Borrow<'a, 'd, ID, P, R>);
type Stored<'d, T, ID, S, P, R> = tail::Table<T, ID, S, recv::State<'d, P, R>>;
type Current<'a, 'd, T, ID, S, P, R> =
    raw::Row<'a, occupied::Entry<'a, T, ID>, S, recv::State<'d, P, R>>;
type Grant<'a, 'd, T, ID, S, P, R> =
    raw::Row<'a, borrows::Grant<'a, T, ID>, S, recv::State<'d, P, R>>;

pub struct Parking<'d, R = ()> {
    pub(crate) events: pool::Lanes<event::Completion<'d, R>>,
}

impl<R> Parking<'_, R> {
    pub(crate) fn try_new(
        conns: conn::Capacity,
        bufs: settings::Buffers,
    ) -> Result<Self, dope_net::Resource> {
        let conns = conns.entries().get();
        let events = usize::from(bufs.into_nonzero().get()) + conns;
        let plan = pool::Plan::new(events, conns)
            .map_err(dope_net::ConfigError::ReceiveLayout)
            .map_err(dope_net::Resource::Config)?;
        Ok(Self {
            events: pool::Lanes::try_new(plan).map_err(dope_net::Resource::Allocation)?,
        })
    }
}

pub struct Retained<'d, R = ()> {
    pub(crate) events: Parking<'d, R>,
    pub(crate) credit: credit::Storage<'d>,
}

impl<'d, R> Retained<'d, R> {
    pub(crate) fn try_new(
        conns: conn::Capacity,
        bufs: settings::Buffers,
        credit: credit::Storage<'d>,
    ) -> Result<Self, dope_net::Resource> {
        Ok(Self {
            events: Parking::try_new(conns, bufs)?,
            credit,
        })
    }
}

const _: () = assert!(
    (SLOT_MASK as usize)
        .checked_add(u16::MAX as usize)
        .is_some()
);
