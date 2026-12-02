use std::{marker, mem, net, num::NonZero};

use dope_core::driver::{
    result,
    route::{Epoch, Identity, KeyTag, table},
};
use o3::{
    alloc,
    buffer::{
        pool,
        resident::{Budget, Charge},
    },
    depot::{capacity, queue::ring},
    mem::slot,
};

use crate::network::datagram::{
    RejectCause,
    send::{self, owners},
};

pub(in crate::network::datagram) struct Pending<
    'd,
    ID: Identity,
    B = pool::Cursor,
    M: send::Mode = send::Plain,
> {
    queue: ring::Fifo<send::Queued<'d, B, M>>,
    series: Series,
    route: marker::PhantomData<fn() -> ID>,
}

pub(in crate::network::datagram) struct Back<'a, 'd, ID: Identity, B, M: send::Mode> {
    charge: Option<Charge<'d>>,
    entry: ring::Vacant<'a, ring::Fifo<send::Queued<'d, B, M>>>,
    owner: owners::Queued<'d, ID>,
}

/// Borrows the initialized head until submission or retirement consumes it.
pub(in crate::network::datagram) struct Front<'a, 'd, ID: Identity, B, M: send::Mode> {
    entry: ring::Front<'a, ring::Fifo<send::Queued<'d, B, M>>>,
    owner: owners::Queued<'d, ID>,
    series: &'a mut Series,
}

struct Series(Option<Epoch>);

impl<'d, ID: Identity, B, M: send::Mode> Pending<'d, ID, B, M> {
    pub(in crate::network::datagram) fn try_new(
        capacity: table::Capacity,
    ) -> Result<Self, alloc::Error> {
        Ok(Self {
            queue: ring::Fifo::try_new(capacity.count())?,
            series: Series(Some(Epoch::INITIAL)),
            route: marker::PhantomData,
        })
    }

    pub(in crate::network::datagram) fn back(
        &mut self,
    ) -> Result<Back<'_, 'd, ID, B, M>, RejectCause> {
        let queued = self.queue.count();
        let owner = self
            .series
            .back(queued)
            .ok_or(RejectCause::IdentityExhausted)?;
        let entry = self.queue.vacant().ok_or(RejectCause::QueueFull)?;
        Ok(Back {
            charge: None,
            entry,
            owner,
        })
    }

    pub(in crate::network::datagram) fn front(&mut self) -> Option<Front<'_, 'd, ID, B, M>> {
        let Self { queue, series, .. } = self;
        let owner = series.front()?;
        let entry = queue.front_entry()?;
        Some(Front {
            entry,
            owner,
            series,
        })
    }

    pub(in crate::network::datagram) fn pop(
        &mut self,
    ) -> Option<(
        owners::Queued<'d, ID>,
        slot::Occupied<'_, send::Queued<'d, B, M>>,
    )> {
        Some(self.front()?.pop())
    }

    pub(in crate::network::datagram) fn is_empty(&self) -> bool {
        self.queue.is_empty()
    }

    pub(in crate::network::datagram) fn advance_to(&mut self, floor: Option<Epoch>) {
        self.series.0 = self
            .series
            .0
            .zip(floor)
            .map(|(current, floor)| current.max(floor));
    }

    pub(in crate::network::datagram) fn next_generation(&self) -> Option<Epoch> {
        // Queued entries already own identities even before their first submission.
        self.series.after(self.queue.count().raw())
    }
}

impl<'a, 'd, ID: Identity, B, M: send::Mode> Back<'a, 'd, ID, B, M> {
    pub(in crate::network::datagram) fn charge(
        mut self,
        budget: Option<Budget<'d>>,
        size: Option<NonZero<usize>>,
    ) -> Result<Self, RejectCause> {
        if let Some(size) = size {
            let budget = budget.ok_or(RejectCause::BudgetMissing {
                required: size.get(),
            })?;
            self.charge = Some(budget.try_charge(size.get()).map_err(|error| {
                let (required, free) = error.into_parts();
                RejectCause::Resident {
                    required,
                    available: free,
                }
            })?);
        }
        Ok(self)
    }

    pub(in crate::network::datagram) fn push(
        self,
        value: o3::buffer::bytes::bounded::Value<B>,
        addr: net::SocketAddr,
        control: M::Queued,
    ) -> owners::Queued<'d, ID> {
        self.entry.push_back(send::Queued {
            payload: send::Payload {
                destination: addr,
                value,
            },
            charge: self.charge,
            control,
        });
        self.owner
    }
}

impl<'a, 'd, ID: Identity, B, M: send::Mode> Front<'a, 'd, ID, B, M> {
    pub(in crate::network::datagram) fn control(&self) -> &M::Queued {
        &self.entry.get().control
    }

    pub(in crate::network::datagram) fn pop(
        self,
    ) -> (
        owners::Queued<'d, ID>,
        slot::Occupied<'a, send::Queued<'d, B, M>>,
    ) {
        self.series.advance_by(1);
        (self.owner, self.entry.detach())
    }
}

impl Series {
    fn front<'d, ID: Identity>(&self) -> Option<owners::Queued<'d, ID>> {
        Some(owners::Queued::new(self.0?.get()))
    }

    fn back<'d, ID: Identity>(&self, queued: capacity::Count) -> Option<owners::Queued<'d, ID>> {
        Some(owners::Queued::new(self.after(queued.raw())?.get()))
    }

    fn advance_by(&mut self, count: u32) {
        self.0 = self.after(count);
    }

    fn after(&self, count: u32) -> Option<Epoch> {
        self.0?.checked_add(u64::from(count))
    }
}

const _: () = {
    assert!(mem::size_of::<Series>() == mem::size_of::<u64>());
    type Transfer = send::Transfer<'static, KeyTag<0>>;
    assert!(mem::size_of::<Result<Transfer, result::SubmitError>>() == mem::size_of::<Transfer>());
    assert!(
        mem::align_of::<Result<Transfer, result::SubmitError>>() == mem::align_of::<Transfer>()
    );
    assert!(
        mem::size_of::<Pending<'static, KeyTag<0>>>()
            == mem::size_of::<ring::Fifo<send::Queued<'static>>>() + mem::size_of::<u64>()
    );
};
