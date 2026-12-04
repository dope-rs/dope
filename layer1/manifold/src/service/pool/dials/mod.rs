use std::{cell::Cell, marker, mem, ptr::NonNull};

use crate::client::conn::open;
use dope_core::driver::route::{
    Identity, KeyTag, indices,
    table::{self, conn},
};
use dope_net::tcp::Tcp;
use o3::{
    alloc::{self, array},
    depot::{arena::slab::key, capacity},
};

use crate::{
    client::attempt,
    service::{
        self,
        pool::{self, members::Update},
    },
};

mod connect;
pub(super) use connect::Connect;

#[derive(Clone, Copy)]
pub(super) enum State {
    Ready,
    Submitted(pool::Target),
    Connected(pool::Target),
    Closed,
}

pub(super) struct Dial<'d, ID: Identity> {
    pub(super) generation: Cell<key::Generation>,
    pub(super) next: Cell<Option<Ready<'d, ID>>>,
    pub(super) state: Cell<State>,
    pub(super) slot: indices::SlotIndex,
    brand: marker::PhantomData<attempt::Id<'d, ID>>,
}

pub(super) struct Ready<'d, ID: Identity>(pub(super) NonNull<Dial<'d, ID>>);

pub(super) struct Chain<'d, ID: Identity> {
    pub(super) front: Ready<'d, ID>,
    pub(super) back: NonNull<Cell<Option<Ready<'d, ID>>>>,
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

enum Tail<'a, 'd, ID: Identity> {
    First(&'a mut Option<Chain<'d, ID>>),
    Last(&'a mut Chain<'d, ID>),
}

pub(super) struct Dials<'d, ID: Identity, T: dope_net::Transport> {
    pub(super) ready: Queue<'d, ID, T>,
    pub(super) active: u32,
    depleted: Option<attempt::Id<'d, ID>>,
    pub(super) needs_poll: bool,
    records: array::raw::Block<Dial<'d, ID>, usize>,
}

impl<ID: Identity> Default for Dial<'_, ID> {
    fn default() -> Self {
        Self {
            generation: Cell::new(key::Generation::MIN),
            next: Cell::new(None),
            state: Cell::new(State::Ready),
            slot: indices::SlotIndex::ZERO,
            brand: marker::PhantomData,
        }
    }
}

impl<'d, ID: Identity> Dial<'d, ID> {
    fn try_requeue(&self, ready: Tail<'_, 'd, ID>) -> Result<(), attempt::Id<'d, ID>> {
        if let Some(epoch) = self.generation.get().checked_add(1) {
            self.generation.set(epoch);
            self.state.set(State::Ready);
            self.next.set(None);
            ready.push_back(Ready(NonNull::from(self)));
            Ok(())
        } else {
            self.state.set(State::Closed);
            Err(attempt::Id::from_epoch(self.slot, self.generation.get()))
        }
    }

    fn matches(&self, key: attempt::Id<'d, ID>) -> bool {
        self.generation.get() == key.generation()
    }

    pub(super) fn active(&self) -> Option<pool::Target> {
        let (State::Submitted(target) | State::Connected(target)) = self.state.get() else {
            return None;
        };
        Some(target)
    }
}

impl<'d, ID: Identity, T: dope_net::Transport> Held<'d, ID, T> {
    pub(super) fn released(&self, update: Update) -> Queue<'d, ID, T> {
        let front = self.chain.front.0;
        if let Update::Exhausted = update {
            let dial = unsafe { front.as_ref() };
            let key = attempt::Id::from_epoch(dial.slot, dial.generation.get());
            return Queue::Rejected(Some((key, open::Exhaustion::Identity)));
        }
        Queue::Open(Some(Chain {
            front: Ready(front),
            back: self.chain.back,
        }))
    }
}

impl<T: dope_net::Transport, ID: Identity> Queue<'_, ID, T> {
    pub(super) const EMPTY: Self = Self::Open(None);

    const LAYOUT: () = {
        assert!(
            mem::size_of::<Self>()
                <= mem::size_of::<Held<'_, ID, T>>() + mem::align_of::<Held<'_, ID, T>>()
        );
        assert!(mem::align_of::<Self>() == mem::align_of::<Held<'_, ID, T>>());
    };
}

impl<'a, 'd, ID: Identity> From<&'a mut Option<Chain<'d, ID>>> for Tail<'a, 'd, ID> {
    fn from(chain: &'a mut Option<Chain<'d, ID>>) -> Self {
        match chain {
            Some(chain) => Self::Last(chain),
            None => Self::First(chain),
        }
    }
}

impl<'d, ID: Identity> Tail<'_, 'd, ID> {
    fn push_back(self, ready: Ready<'d, ID>) {
        let back = NonNull::from(unsafe { &ready.0.as_ref().next });
        match self {
            Self::First(chain) => {
                *chain = Some(Chain { front: ready, back });
            }
            Self::Last(chain) => {
                unsafe { chain.back.as_ref() }.set(Some(ready));
                chain.back = back;
            }
        }
    }
}

impl<'d, ID: Identity, T: dope_net::Transport> Dials<'d, ID, T> {
    pub(super) fn try_new(cap: conn::Capacity) -> Result<Self, alloc::Error> {
        let () = Queue::<ID, T>::LAYOUT;
        let mut records =
            array::raw::Block::try_new(cap.entries().get(), ())?.repeat_with(Dial::default);
        for (record, index) in records.iter_mut().zip(table::Capacity::from(cap)) {
            record.slot = index;
        }
        let mut ready = None;
        for record in records.iter() {
            Tail::from(&mut ready).push_back(Ready(NonNull::from(record)));
        }
        Ok(Self {
            ready: Queue::Open(ready),
            active: 0,
            depleted: None,
            needs_poll: false,
            records,
        })
    }

    pub(super) fn get(&self, key: attempt::Id<'d, ID>) -> Option<NonNull<Dial<'d, ID>>> {
        let dial = self.records.get(key.index().into_usize())?;
        dial.matches(key).then_some(NonNull::from(dial))
    }

    pub(super) const fn capacity(&self) -> capacity::Count {
        capacity::Count::new(*self.records.extent() as u32)
    }

    pub(super) fn active(&self, key: attempt::Id<'d, ID>) -> Option<pool::MemberKey> {
        Some(unsafe { self.get(key)?.as_ref() }.active()?.member)
    }

    pub(super) fn connection(&mut self, key: attempt::Id<'d, ID>) -> Option<Connect<'_, 'd, ID>> {
        let dial = unsafe { self.get(key)?.as_ref() };
        let State::Submitted(target) = dial.state.get() else {
            return None;
        };
        Some(Connect { dial, target })
    }

    /// Member admission has finished; every terminal attempt releases its own dial slot.
    pub(super) fn requeue(&mut self, dial: &Dial<'d, ID>, present: bool) {
        self.active -= 1;
        let ready = match &mut self.ready {
            Queue::Open(chain) => Tail::from(chain),
            Queue::Deferred(held) => Tail::Last(&mut held.chain),
            Queue::Rejected(_) => {
                dial.state.set(State::Closed);
                self.refresh(present);
                return;
            }
        };
        if let Err(key) = dial.try_requeue(ready) {
            self.depleted = Some(key);
        }
        self.refresh(present);
    }

    /// Closing the dial does not depend on the continued existence of its member.
    pub(super) fn close(&mut self, key: attempt::Id<'d, ID>) -> Option<pool::Target> {
        let dial = unsafe { self.get(key)?.as_ref() };
        let target = dial.active()?;
        dial.state.set(State::Closed);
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

/// Retaining `Target` in active states does not enlarge this state machine.
const _: [(); mem::size_of::<State>()] =
    [(); mem::size_of::<pool::Target>() + mem::size_of::<usize>()];
const _: [(); mem::size_of::<Dial<'_, KeyTag<0>>>()] = [(); 40];
const _: [(); mem::size_of::<Ready<'_, KeyTag<0>>>()] = [(); mem::size_of::<usize>()];
const _: [(); mem::size_of::<Option<Ready<'_, KeyTag<0>>>>()] = [(); mem::size_of::<usize>()];
const _: [(); mem::size_of::<Chain<'_, KeyTag<0>>>()] = [(); 2 * mem::size_of::<usize>()];
const _: [(); mem::size_of::<Queue<'_, KeyTag<0>, Tcp>>()] = [(); 96];
const _: [(); mem::size_of::<Tail<'_, '_, KeyTag<0>>>()] = [(); 2 * mem::size_of::<usize>()];
const _: [(); mem::size_of::<Dials<'_, KeyTag<0>, Tcp>>()] = [(); 128];
