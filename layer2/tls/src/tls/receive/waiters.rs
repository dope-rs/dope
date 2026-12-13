use std::{mem, ops::ControlFlow};

use o3::{
    alloc,
    base::num::bounded,
    depot::{
        array::Index,
        queue::{indexed::lanes, links, tagged::entry},
    },
};

use dope::core::driver::{receive::credit, route, route::table::conn, schedule::maint};
use dope::manifold::network::wire::receive::reserve::{self, Resource};

use crate::tls::{SendPool, endpoint::ReceivePool};

type Capacity = bounded::raw::U32<1, { route::SLOT_MASK as u32 }>;

const LANES: usize = 2;
const RECV: Index<LANES> = Index::at::<0>();
const SEND: Index<LANES> = Index::at::<1>();

fn lane(kind: Resource) -> Index<LANES> {
    match kind {
        Resource::Recv => RECV,
        Resource::Send => SEND,
    }
}

pub struct Blocked<'a, 'd, ID: route::Identity> {
    pub(in crate::tls) waiters: &'a mut Queue<'d, ID>,
    pub(in crate::tls) kind: Resource,
}

pub struct Registration<'a, 'd, ID: route::Identity> {
    slot: lanes::Vacant<'a, credit::Held<'d, ID>, Capacity, LANES>,
    credit: credit::Pending<'d, ID>,
}

pub(crate) struct Queue<'d, ID: route::Identity>(
    lanes::Fixed<credit::Held<'d, ID>, Capacity, LANES>,
);

impl<'d, ID: route::Identity> Queue<'d, ID> {
    pub(crate) fn try_new(capacity: conn::Capacity) -> Result<Self, alloc::Error> {
        Ok(Self(lanes::Fixed::try_new(capacity.bounded())?))
    }

    pub(in crate::tls) fn is_ready(&self, recv: &impl ReceivePool, send: &SendPool) -> bool {
        (!self.0.is_empty(RECV) || (!self.0.is_empty(SEND) && send.available() != 0))
            && recv.has_space()
    }

    pub(in crate::tls) fn retry_ready(
        &mut self,
        recv: &impl ReceivePool,
        send: &SendPool,
        work: maint::Work<'_, 'd>,
    ) -> ControlFlow<()> {
        let front = match self.0.front(RECV) {
            Ok(front) => front,
            Err(queue) => match queue.front(SEND) {
                Ok(front) if send.available() != 0 => front,
                _ => return ControlFlow::Continue(()),
            },
        };
        if !recv.has_space() {
            return ControlFlow::Continue(());
        }
        let Some(_permit) = work.permit() else {
            return ControlFlow::Break(());
        };
        front.into_payload().into_inner().retry();
        ControlFlow::Continue(())
    }
}

impl<'a, 'd, ID: route::Identity> reserve::Wait<'d, ID> for Blocked<'a, 'd, ID> {
    type Registration = Registration<'a, 'd, ID>;

    fn register(
        self,
        credit: credit::Pending<'d, ID>,
    ) -> Result<Self::Registration, entry::Error<Capacity>> {
        let index = links::Index::from(credit.id().slot().index());
        Ok(Registration {
            slot: self.waiters.0.try_vacant(index, lane(self.kind))?,
            credit,
        })
    }
}

impl<ID: route::Identity> reserve::Registration for Registration<'_, '_, ID> {
    fn commit(self) {
        self.slot.push_back(self.credit.claim());
    }
}

impl<'d, ID: route::Identity> reserve::Resources<'d, ID> for &mut Queue<'d, ID> {
    fn wake(self, kind: Resource) {
        if let Ok(front) = self.0.front(lane(kind)) {
            front.into_payload().into_inner().retry();
        }
    }

    fn cancel(self, target: credit::Id<'d, ID>) {
        let index = links::Index::from(target.slot().index());
        if let Some(member) = self.0.linked(index)
            && member.get().id() == target
        {
            member.into_payload().into_inner().cancel();
        }
    }
}

const _: () = {
    assert!(
        mem::size_of::<Queue<'_, route::KeyTag<0>>>()
            == 2 * mem::size_of::<usize>() + LANES * 2 * mem::size_of::<u32>()
    );
};
