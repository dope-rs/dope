use std::{marker, mem, ptr};

use dope_core::driver::schedule::ready;
use o3::alloc;

pub(super) use nodes::{NodeView, Nodes};

use crate::network::connection::egress::credit;
use crate::network::connection::egress::credit::wait::store::bound::Bound;
use crate::network::connection::egress::credit::wait::tree;
use dope_net::link::egress::create;

mod bound;
mod nodes;

#[derive(Clone, Copy)]
pub(super) struct Waiting<'d> {
    pub(super) key: ready::Retained<'d>,
    pub(super) amount: credit::Queued,
    pub(super) bypasses: usize,
}

pub(super) struct Granted<'d> {
    pub(super) key: ready::Retained<'d>,
    pub(super) amount: credit::Amount,
}

pub(super) enum Kind {
    Idle,
    Waiting,
    Granted,
}

pub(super) union Payload<'d> {
    idle: (),
    pub(super) waiting: mem::ManuallyDrop<Waiting<'d>>,
    pub(super) granted: mem::ManuallyDrop<Granted<'d>>,
}

pub(super) struct Record<'d> {
    pub(super) kind: Kind,
    pub(super) payload: Payload<'d>,
}

pub(super) enum State<'a, 'd> {
    Idle(Idle<'a, 'd>),
    Waiting(Queued<'a, 'd>),
    Granted(Ready<'a, 'd>),
}

pub(super) struct Idle<'a, 'd>(&'a mut Record<'d>);

pub(super) struct Queued<'a, 'd> {
    record: &'a mut Record<'d>,
    index: tree::Index,
}

pub(super) struct Ready<'a, 'd>(&'a mut Record<'d>);

pub(super) struct Records<'a, 'd> {
    pub(super) pointer: ptr::NonNull<Record<'d>>,
    borrow: marker::PhantomData<&'a mut [Record<'d>]>,
}

pub(super) struct Core<'d> {
    pub(super) memory: alloc::raw::Block<Bound<'d, Record<'d>>, (), (), Record<'d>>,
}

impl<'d> Record<'d> {
    const fn idle() -> Self {
        Self {
            kind: Kind::Idle,
            payload: Payload { idle: () },
        }
    }
}

impl<'a, 'd> Idle<'a, 'd> {
    pub(super) fn wait(self, index: tree::Index, waiting: Waiting<'d>) -> Queued<'a, 'd> {
        self.0.payload.waiting = mem::ManuallyDrop::new(waiting);
        self.0.kind = Kind::Waiting;
        Queued {
            record: self.0,
            index,
        }
    }
}

impl<'d> Queued<'_, 'd> {
    pub(super) fn value(&self) -> Waiting<'d> {
        unsafe { *self.record.payload.waiting }
    }

    pub(super) fn replace(self, waiting: Waiting<'d>) -> tree::Waiting {
        self.record.payload.waiting = mem::ManuallyDrop::new(waiting);
        tree::Waiting::new(self.index)
    }

    pub(super) fn proof(self) -> tree::Waiting {
        tree::Waiting::new(self.index)
    }

    pub(super) fn clear(self) -> tree::Waiting {
        self.record.kind = Kind::Idle;
        tree::Waiting::new(self.index)
    }
}

impl<'a, 'd> Ready<'a, 'd> {
    pub(super) fn matches(&self, key: ready::Retained<'d>, amount: credit::Queued) -> bool {
        let granted = unsafe { &*self.0.payload.granted };
        granted.key == key && granted.amount == amount.amount()
    }

    pub(super) fn take(self) -> credit::wait::Resume {
        self.0.kind = Kind::Idle;
        credit::wait::Resume::Granted
    }

    pub(super) fn cancel(self, account: credit::Account<'_, 'd>) -> Idle<'a, 'd> {
        let amount = unsafe { &*self.0.payload.granted }.amount;
        self.0.kind = Kind::Idle;
        unsafe { account.release(amount) };
        Idle(self.0)
    }
}

impl<'d> Core<'d> {
    pub(super) fn try_new(
        lanes: dope_net::link::egress::lane::LaneCount,
    ) -> Result<Self, create::Error> {
        let capacity = Bound::try_new(lanes).map_err(create::Error::Wait)?;
        let memory = alloc::raw::Uninit::try_from_fn(
            capacity,
            (),
            |_| Record::idle(),
            |_| tree::Node::idle(),
        )
        .map_err(alloc::Error::from)
        .map_err(create::Error::Allocation)?;
        Ok(Self { memory })
    }

    pub(super) fn is_busy(&self, lane: credit::Lane<'_, 'd, credit::Ready<'d>>) -> bool {
        let index = tree::Index::from(lane);
        let record = unsafe { self.memory.as_ref().get_unchecked(index.offset()) };
        !matches!(record.kind, Kind::Idle)
    }

    pub(super) fn parts(&mut self) -> (Records<'_, 'd>, Nodes<'_>) {
        let (_, records, nodes) = self.memory.parts_mut();
        (
            Records {
                pointer: ptr::NonNull::from(records).cast(),
                borrow: marker::PhantomData,
            },
            Nodes {
                pointer: ptr::NonNull::from(nodes).cast(),
                borrow: marker::PhantomData,
            },
        )
    }

    pub(super) fn nodes(&self) -> NodeView<'_> {
        NodeView {
            pointer: ptr::NonNull::from(self.memory.tail()).cast(),
            borrow: marker::PhantomData,
        }
    }

    pub(super) fn try_bypass(&mut self, index: tree::Candidate) -> bool {
        let limit = self.memory.extent().len.get() as usize - 1;
        let record = unsafe { self.memory.as_mut().get_unchecked_mut(index.offset()) };
        let waiting = unsafe { &mut *record.payload.waiting };
        if waiting.bypasses >= limit {
            return false;
        }
        waiting.bypasses += 1;
        true
    }
}

impl<'d> Records<'_, 'd> {
    pub(super) fn state(&mut self, index: tree::Index) -> State<'_, 'd> {
        let state = unsafe { &mut *self.pointer.as_ptr().add(index.offset()) };
        match state.kind {
            Kind::Idle => State::Idle(Idle(state)),
            Kind::Waiting => State::Waiting(Queued {
                record: state,
                index,
            }),
            Kind::Granted => State::Granted(Ready(state)),
        }
    }
}

const _: () = {
    assert!(mem::size_of::<Core<'static>>() == 3 * mem::size_of::<usize>());
    assert!(mem::size_of::<Queued<'static, 'static>>() == 2 * mem::size_of::<usize>());
    assert!(mem::size_of::<Ready<'static, 'static>>() == mem::size_of::<usize>());
    assert!(mem::size_of::<NodeView<'static>>() == mem::size_of::<usize>());
    assert!(mem::size_of::<Record<'static>>().is_multiple_of(mem::align_of::<tree::Node>()));
    assert!(
        Bound::<'_, Record<'static>>::stride().is_multiple_of(mem::align_of::<Record<'static>>())
    );
    assert!(Bound::<'_, Record<'static>>::stride().is_multiple_of(mem::align_of::<tree::Node>()));
};
