use std::{marker, mem, net, num::NonZero};

use dope_core::driver::{
    result,
    route::{Identity, KeyTag, table},
};
use o3::{
    alloc,
    base::num::Epoch,
    buffer::{
        self,
        bytes::bounded,
        pool,
        resident::{Budget, Charge},
    },
    depot::{capacity, queue::ring},
    mem::slot,
};

use crate::network::datagram::{
    Queued, RejectCause, Rejected,
    send::{self, Transfer, owners},
};

pub(in crate::network::datagram) struct Pending<
    'd,
    ID: Identity,
    B = pool::Cursor,
    M: send::Mode = send::Plain,
> {
    queue: ring::Fifo<Queued<'d, B, M>>,
    budget: Option<Budget<'d>>,
    series: Series,
    route: marker::PhantomData<fn() -> ID>,
}

pub(in crate::network::datagram) struct Back<'a, 'd, ID: Identity, B, M: send::Mode> {
    budget: Option<Budget<'d>>,
    entry: ring::raw::Vacant<'a, Queued<'d, B, M>>,
    owner: owners::Queued<'d, ID>,
}

/// Borrows the initialized head until submission or retirement consumes it.
pub(in crate::network::datagram) struct Front<'a, 'd, ID: Identity, B, M: send::Mode> {
    entry: ring::raw::Front<'a, Queued<'d, B, M>>,
    owner: owners::Queued<'d, ID>,
    series: &'a mut Series,
}

type Admission<'a, 'd, ID, B, M> = (Back<'a, 'd, ID, B, M>, Option<Charge<'d>>);
type Buffered<A, P> = Result<(A, bounded::Value<P>), Rejected<P>>;

struct Series(Option<Epoch>);

impl<'d, ID: Identity, B, M: send::Mode> Pending<'d, ID, B, M> {
    pub(in crate::network::datagram) fn try_new(
        capacity: table::Capacity,
        first: Epoch,
        budget: Option<Budget<'d>>,
    ) -> Result<Self, alloc::Error> {
        Ok(Self {
            queue: ring::Fifo::try_new(capacity.count())?,
            budget,
            series: Series(Some(first)),
            route: marker::PhantomData,
        })
    }

    pub(in crate::network::datagram) fn back(
        &mut self,
        phase: send::Phase,
    ) -> Result<Back<'_, 'd, ID, B, M>, RejectCause> {
        if let Some(cause) = phase.rejection() {
            return Err(cause);
        }
        let queued = self.queue.count();
        let owner = self
            .series
            .back(queued)
            .ok_or(RejectCause::IdentityExhausted)?;
        let entry = self.queue.vacant().ok_or(RejectCause::QueueFull)?;
        Ok(Back {
            budget: self.budget,
            entry,
            owner,
        })
    }

    pub(in crate::network::datagram) fn admit(
        &mut self,
        phase: send::Phase,
        value: &impl buffer::Residency,
    ) -> Result<Admission<'_, 'd, ID, B, M>, RejectCause> {
        let entry = self.back(phase)?;
        let charge = entry.charge(NonZero::new(value.resident()))?;
        Ok((entry, charge))
    }

    pub(in crate::network::datagram) fn admit_buffer<P>(
        &mut self,
        phase: send::Phase,
        value: P,
    ) -> Buffered<Admission<'_, 'd, ID, B, M>, P>
    where
        P: buffer::Residency + buffer::raw::Source,
    {
        let admitted = match self.admit(phase, &value) {
            Ok(parts) => parts,
            Err(cause) => return Err(Rejected::new(value, cause)),
        };
        let value = bounded::Value::try_new(value).map_err(|rejected| {
            let (value, error) = rejected.into_parts();
            Rejected::new(value, RejectCause::Transfer(error))
        })?;
        Ok((admitted, value))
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

    pub(in crate::network::datagram) fn is_empty(&self) -> bool {
        self.queue.is_empty()
    }
}

impl<'d, ID: Identity, B, M: send::Mode> Back<'_, 'd, ID, B, M> {
    pub(in crate::network::datagram) fn charge(
        &self,
        size: Option<NonZero<usize>>,
    ) -> Result<Option<Charge<'d>>, RejectCause> {
        let Some(size) = size else { return Ok(None) };
        let budget = self.budget.ok_or(RejectCause::BudgetMissing {
            required: size.get(),
        })?;
        Ok(Some(budget.try_charge(size.get()).map_err(|error| {
            let (required, free) = error.into_parts();
            RejectCause::Resident {
                required,
                available: free,
            }
        })?))
    }

    pub(in crate::network::datagram) fn push(
        self,
        value: bounded::Value<B>,
        addr: net::SocketAddr,
        control: M::Queued,
        charge: Option<Charge<'d>>,
    ) -> owners::Queued<'d, ID> {
        self.entry.push_back((
            send::Payload {
                destination: addr,
                value,
            },
            (charge, control),
        ));
        self.owner
    }
}

impl<'a, 'd, ID: Identity, B, M: send::Mode> Front<'a, 'd, ID, B, M> {
    pub(in crate::network::datagram) fn pop(
        self,
    ) -> (owners::Queued<'d, ID>, slot::Occupied<'a, Queued<'d, B, M>>) {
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
    assert!(
        size_of::<Result<Transfer<'_, KeyTag<0>>, result::SubmitError>>()
            == if cfg!(target_os = "macos") {
                32
            } else {
                size_of::<Transfer<'_, KeyTag<0>>>()
            }
    );
    assert!(
        mem::align_of::<Result<Transfer<'_, KeyTag<0>>, result::SubmitError>>()
            == mem::align_of::<Transfer<'_, KeyTag<0>>>()
    );
    assert!(
        mem::size_of::<Pending<'_, KeyTag<0>>>()
            == mem::size_of::<ring::Fifo<Queued<'_, pool::Cursor, send::Plain>>>()
                + mem::size_of::<u64>()
                + mem::size_of::<Option<Budget<'_>>>()
    );
};
