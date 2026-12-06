use std::mem;

use crate::client::conn::open;
use dope_core::driver::route::{
    Identity, KeyTag, indices,
    table::{self, conn},
};
use dope_net::tcp::Tcp;
use o3::{
    alloc::{self, array},
    base::num::bounded,
    depot::{arena::slab::key, capacity},
};

use crate::{
    client::attempt,
    service::{
        self,
        pool::{self, members::Update},
    },
};

pub(super) mod sealed;

#[derive(Clone, Copy)]
enum Stage {
    Submitted,
    Connected,
}

struct Dial<'d, ID: Identity> {
    epoch: key::Generation,
    stage: Option<Stage>,
    value: sealed::Value<'d, ID>,
}

pub(super) struct Retiring<'a, 'd, ID: Identity, T: dope_net::Transport> {
    owner: &'a mut Dials<'d, ID, T>,
    key: attempt::Id<'d, ID>,
}

/// Dropping admission leaves the submitted dial owned by its transport finalizer.
pub(super) struct Connect<'a, 'd, ID: Identity> {
    dial: &'a mut Dial<'d, ID>,
    target: pool::Target,
}

impl<ID: Identity> Connect<'_, '_, ID> {
    pub(super) const fn target(&self) -> pool::Target {
        self.target
    }

    pub(super) fn commit(self, target: pool::Target) {
        self.dial.value = sealed::Value { target };
        self.dial.stage = Some(Stage::Connected);
    }
}

#[derive(Clone, Copy)]
pub(super) struct Chain<'d, ID: Identity> {
    front: attempt::Id<'d, ID>,
    back: bounded::raw::U32<0, { u32::MAX - 1 }>,
}

pub(super) struct Held<'d, ID: Identity, T: dope_net::Transport> {
    pub(super) chain: Chain<'d, ID>,
    pub(super) target: pool::Target,
    pub(super) plan: attempt::StreamTarget<T>,
}

pub(super) enum Queue<'d, ID: Identity, T: dope_net::Transport> {
    Open(Option<Chain<'d, ID>>),
    Deferred(Held<'d, ID, T>),
    Rejected(Option<(attempt::Id<'d, ID>, open::Exhaustion)>),
}

pub(super) struct Dials<'d, ID: Identity, T: dope_net::Transport> {
    pub(super) ready: Queue<'d, ID, T>,
    pub(super) active: u32,
    depleted: Option<attempt::Id<'d, ID>>,
    pub(super) needs_poll: bool,
    records: array::raw::Block<Dial<'d, ID>, capacity::Count>,
}

impl<'d, ID: Identity> Chain<'d, ID> {
    pub(super) fn first(&self) -> attempt::Id<'d, ID> {
        self.front
    }
}

impl<'d, ID: Identity, T: dope_net::Transport> Held<'d, ID, T> {
    pub(super) fn released(&self, update: Update) -> Queue<'d, ID, T> {
        if let Update::Exhausted = update {
            return Queue::Rejected(Some((self.chain.front, open::Exhaustion::Identity)));
        }
        Queue::Open(Some(self.chain))
    }
}

impl<T: dope_net::Transport, ID: Identity> Queue<'_, ID, T> {
    const LAYOUT: () = {
        assert!(
            mem::size_of::<Self>()
                <= mem::size_of::<Held<'_, ID, T>>() + mem::align_of::<Held<'_, ID, T>>()
        );
        assert!(mem::align_of::<Self>() == mem::align_of::<Held<'_, ID, T>>());
    };
}

impl<'d, ID: Identity, T: dope_net::Transport> Dials<'d, ID, T> {
    pub(super) fn try_new(cap: conn::Capacity) -> Result<Self, alloc::Error> {
        let () = Queue::<ID, T>::LAYOUT;
        let domain = table::Capacity::from(cap);
        let mut slot = indices::SlotIndex::ZERO;
        let epoch = key::Generation::MIN;
        let front = attempt::Id::from_epoch(slot, epoch);
        let records = array::raw::Block::try_new(cap.entries(), ())?.repeat_with(|| {
            let next = domain.next(slot).map(|index| {
                slot = index;
                attempt::Id::from_epoch(index, epoch)
            });
            Dial {
                epoch,
                stage: None,
                value: sealed::Value { next },
            }
        });
        Ok(Self {
            ready: Queue::Open(Some(Chain {
                front,
                back: slot.index().widen(),
            })),
            active: 0,
            depleted: None,
            needs_poll: false,
            records,
        })
    }

    fn current(
        &mut self,
        key: attempt::Id<'d, ID>,
    ) -> Option<(&mut Dial<'d, ID>, Stage, pool::Target)> {
        let dial = self.records.get_mut(key.index().into_usize())?;
        let (stage, target) = sealed::active(dial, key)?;
        Some((dial, stage, target))
    }

    pub(super) const fn capacity(&self) -> capacity::Count {
        *self.records.extent()
    }

    pub(super) fn active(&self, key: attempt::Id<'d, ID>) -> Option<pool::MemberKey> {
        let dial = self.records.get(key.index().into_usize())?;
        Some(sealed::active(dial, key)?.1.member)
    }

    pub(super) fn connection(&mut self, key: attempt::Id<'d, ID>) -> Option<Connect<'_, 'd, ID>> {
        let (dial, Stage::Submitted, target) = self.current(key)? else {
            return None;
        };
        Some(Connect { dial, target })
    }

    pub(super) fn retiring(
        &mut self,
        key: attempt::Id<'d, ID>,
    ) -> Option<(pool::Target, Retiring<'_, 'd, ID, T>)> {
        let (_, _, target) = self.current(key)?;
        Some((target, Retiring { owner: self, key }))
    }

    /// Closing the dial does not depend on the continued existence of its member.
    pub(super) fn close(&mut self, key: attempt::Id<'d, ID>) -> Option<pool::Target> {
        let (dial, _, target) = self.current(key)?;
        dial.stage = None;
        self.active -= 1;
        Some(target)
    }

    pub(super) fn refresh(&mut self, present: bool) {
        self.needs_poll = match self.ready {
            Queue::Open(Some(_)) | Queue::Deferred(_) => present,
            Queue::Rejected(Some(_)) => self.active == 0,
            Queue::Open(None) | Queue::Rejected(None) => false,
        };
        if self.active == 0
            && let Some(key) = self.depleted
            && matches!(self.ready, Queue::Open(None))
        {
            self.ready = Queue::Rejected(Some((key, open::Exhaustion::Identity)));
            self.needs_poll = true;
        }
    }

    pub(super) fn resume(&mut self) {
        self.needs_poll = matches!(self.ready, Queue::Open(Some(_)) | Queue::Deferred(_));
    }

    /// Retain the first permanent opening failure until every issued connection retires.
    /// Takes one ready terminal notification without changing ordinary dial readiness.
    pub(super) fn terminal<E>(&mut self) -> service::Opening<'d, E, ID> {
        if let Queue::Rejected(cause) = &mut self.ready {
            self.needs_poll = false;
            if self.active == 0
                && let Some((attempt, error)) = cause.take()
            {
                return service::Opening::Failed {
                    attempt,
                    error: error.into(),
                };
            }
        }
        service::Opening::Idle
    }

    pub(super) fn is_deferred(&self) -> bool {
        matches!(self.ready, Queue::Deferred(_))
    }
}

const _: [(); mem::size_of::<Dial<'_, KeyTag<0>>>()] =
    [(); mem::size_of::<pool::Target>() + mem::size_of::<usize>()];
const _: [(); mem::size_of::<Chain<'_, KeyTag<0>>>()] = [(); 2 * mem::size_of::<usize>()];
const _: [(); mem::size_of::<Queue<'_, KeyTag<0>, Tcp>>()] = [(); 96];
const _: [(); mem::size_of::<Dials<'_, KeyTag<0>, Tcp>>()] = [(); 128];
const _: [(); mem::size_of::<Connect<'_, '_, KeyTag<0>>>()] =
    [(); mem::size_of::<(&mut Dial<'_, KeyTag<0>>, pool::Target)>()];
const _: () = assert!(
    mem::size_of::<Connect<'_, '_, KeyTag<0>>>()
        <= mem::size_of::<(&mut (), indices::SlotIndex, pool::Target)>()
);
