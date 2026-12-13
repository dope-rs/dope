use std::mem;

use dope_core::driver::route::{Identity, KeyTag, table::conn};
use dope_net::tcp::Tcp;
use o3::{
    alloc,
    depot::{capacity, queue::indexed::fifo},
};

use crate::{
    client::{attempt, conn::open},
    service::{
        self,
        pool::{self, Brand, Target, members::Update},
    },
};

pub(super) enum Stage {
    Submitted,
    Connected,
}

type Records<'d, ID> = fifo::Recycle<Target<Brand<'d, ID>>, Stage, attempt::Tag<'d, ID>>;
type Next<'a, 'd, ID, T> = (
    fifo::Available<'a, Target<Brand<'d, ID>>, Stage, attempt::Tag<'d, ID>, { u32::MAX }>,
    Option<&'a Held<'d, ID, T>>,
);

/// Dropping admission leaves the submitted dial owned by its transport finalizer.
pub(super) struct Connect<'a, B>(fifo::Active<'a, Target<B>, Stage>);

impl<B: Copy> Connect<'_, B> {
    pub(super) const fn target(&self) -> Target<B> {
        *self.0.value()
    }

    pub(super) fn commit(self, target: Target<B>) {
        self.0.update(target, Stage::Connected);
    }
}

pub(super) struct Held<'d, ID: Identity, T: dope_net::Transport> {
    pub(super) target: Target<Brand<'d, ID>>,
    pub(super) plan: attempt::StreamTarget<T>,
}

pub(super) enum Queue<'d, ID: Identity, T: dope_net::Transport> {
    Open,
    Deferred(Held<'d, ID, T>),
    Rejected(Option<(attempt::Id<'d, ID>, open::Exhaustion)>),
}

pub(super) struct Dials<'d, ID: Identity, T: dope_net::Transport> {
    pub(super) ready: Queue<'d, ID, T>,
    pub(super) active: u32,
    depleted: Option<attempt::Id<'d, ID>>,
    pub(super) needs_poll: bool,
    records: Records<'d, ID>,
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
        Ok(Self {
            ready: Queue::Open,
            active: 0,
            depleted: None,
            needs_poll: false,
            records: fifo::Recycle::try_new(cap.entries())?,
        })
    }

    pub(super) const fn capacity(&self) -> capacity::Count {
        self.records.capacity()
    }

    pub(super) fn front(&mut self) -> Option<Next<'_, 'd, ID, T>> {
        let plan = match &self.ready {
            Queue::Open => None,
            Queue::Deferred(held) => Some(held),
            Queue::Rejected(_) => return None,
        };
        Some((self.records.front()?, plan))
    }

    pub(super) fn release(&mut self, update: Update) {
        self.ready = if let Update::Exhausted = update {
            let Some(key) = self.records.first() else {
                unreachable!("deferred")
            };
            Queue::Rejected(Some((
                attempt::Id::from_handle(key),
                open::Exhaustion::Identity,
            )))
        } else {
            Queue::Open
        };
    }

    pub(super) fn active(
        &self,
        key: attempt::Id<'d, ID>,
    ) -> Option<pool::MemberKey<Brand<'d, ID>>> {
        Some(self.records.get(key.handle())?.member)
    }

    pub(super) fn connection(
        &mut self,
        key: attempt::Id<'d, ID>,
    ) -> Option<Connect<'_, Brand<'d, ID>>> {
        let active = self.records.get_mut(key.handle())?;
        if !matches!(active.phase(), Stage::Submitted) {
            return None;
        }
        Some(Connect(active))
    }

    pub(super) fn retire(
        &mut self,
        key: attempt::Id<'d, ID>,
        present: bool,
    ) -> Option<Target<Brand<'d, ID>>> {
        let (target, retired) = self.records.remove(key.handle())?;
        self.active -= 1;
        if matches!(self.ready, Queue::Rejected(_)) {
            self.refresh(present);
        } else if retired.requeue().is_some() {
            self.needs_poll = present;
        } else {
            self.depleted = Some(key);
            self.refresh(present);
        }
        Some(target)
    }

    /// Closing the dial does not depend on the continued existence of its member.
    pub(super) fn close(&mut self, key: attempt::Id<'d, ID>) -> Option<Target<Brand<'d, ID>>> {
        let (target, _) = self.records.remove(key.handle())?;
        self.active -= 1;
        Some(target)
    }

    pub(super) fn refresh(&mut self, present: bool) {
        self.needs_poll = match self.ready {
            Queue::Open if self.records.first().is_none() => {
                if self.active == 0
                    && let Some(key) = self.depleted
                {
                    self.ready = Queue::Rejected(Some((key, open::Exhaustion::Identity)));
                    true
                } else {
                    false
                }
            }
            Queue::Open | Queue::Deferred(_) => present,
            Queue::Rejected(Some(_)) => self.active == 0,
            Queue::Rejected(None) => false,
        };
    }

    pub(super) fn resume(&mut self) {
        self.needs_poll =
            !matches!(self.ready, Queue::Rejected(_)) && self.records.first().is_some();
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

const _: [(); Records::<'_, KeyTag<0>>::ROW_SIZE] =
    [(); mem::size_of::<Target<()>>() + mem::size_of::<usize>()];
const _: [(); mem::size_of::<Queue<'_, KeyTag<0>, Tcp>>()] = [(); 80];
const _: [(); mem::size_of::<Dials<'_, KeyTag<0>, Tcp>>()] = [(); 128];
const _: [(); mem::size_of::<Connect<'_, ()>>()] = [(); mem::size_of::<usize>()];
