use dope_core::driver::{
    receive::credit,
    route::{SLOT_MASK, table::conn},
    settings,
};
pub use loan::Loan;
use o3::depot::queue::pool;
pub(in crate::network::connection::pool::recv) use seal::Seal;

use crate::network::connection::event;

mod loan;
pub mod queue;
pub mod raw;
mod seal;
pub mod tail;

pub struct Parking<'d, R = ()> {
    pub(crate) events: pool::Lanes<event::Completion<'d, R>>,
}

impl<'d, R> Parking<'d, R> {
    pub(crate) fn try_new(conns: conn::Capacity, bufs: settings::Buffers) -> std::result::Result<Self, dope_net::Resource> {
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
    ) -> std::result::Result<Self, dope_net::Resource> {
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
