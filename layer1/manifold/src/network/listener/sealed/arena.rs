use std::{marker::PhantomData, num::NonZero, ops::ControlFlow};

use crate::network::{
    self, Physical,
    conn::{
        egress::{credit, exec, reserve::demand},
        pool::send,
        setup::Native,
        slot::transmit::direct,
    },
    listener::{
        self, DirectHome, Field, HeaderId, Prefix, Tag,
        conn::write,
        writer::{flow, memory, state},
    },
    wire,
};
use dope_core::driver::{self, route::Identity, schedule::ready};
use dope_net::link::egress::data;
use o3::{
    alloc,
    base::{Either, cell::region},
    buffer,
    depot::{
        arena::{linked::row::Ends, pool::recycle},
        capacity,
        queue::pool::fair::credit::Row,
    },
    mem::slot,
};

type Token<'d> = region::Token<region::Identity<'d, 1>>;
type Stock<'d, ID> = recycle::Stock<'d, Tag<ID>, (), Field<'d, ID>, false>;
type Available<'a, 'd, ID> = (&'a Waiting<'d, ID, Prefix<'d, ID, ()>>, &'a Stock<'d, ID>);
type Selection<'a, 'd, ID, B, K> =
    Result<state::Held<'a, 'd, ID, B, K>, (Deferred, Physical<'d, ID>, ready::Target<'d>)>;

pub(in crate::network::listener) struct Arena<
    'd,
    ID: Identity,
    B: data::Payload<'d>,
    K: Copy,
    N: Native<'d>,
> {
    pub(in crate::network::listener) direct: super::Direct<'d, ID, B, K>,
    waiting: Option<Waiting<'d, ID, DirectHome<'d, ID, B, K>>>,
    pub(in crate::network::listener) headers: Gate<'d, ID>,
    native: PhantomData<fn() -> N>,
}

impl<'d, ID: Identity, B: data::Payload<'d>, K: Copy, N: Native<'d>> Arena<'d, ID, B, K, N> {
    pub(in crate::network::listener) fn bind(
        direct: super::Direct<'d, ID, B, K>,
        store: Headers<'d, ID>,
        columns: network::Shared<'d, ID, super::Columns<'d, ID, B, K>>,
        owner: driver::Reference<'d>,
    ) -> Self {
        let (slots, headers) = columns.split();
        Self {
            direct,
            waiting: slots.some().map(|permits| Waiting { permits, owner }),
            headers: Gate {
                store,
                waiting: headers.some().map(|permits| Waiting { permits, owner }),
            },
            native: PhantomData,
        }
    }

    pub(in crate::network::listener) fn headers_for<M: exec::Mode>(
        &self,
    ) -> Option<Available<'_, 'd, ID>> {
        if const {
            matches!(M::EXECUTION, exec::Execution::Fallible)
                || <listener::Reserve<M> as demand::Mode>::MAY_QUEUE
        } {
            self.headers.available()
        } else {
            None
        }
    }

    fn cancel_head<M: exec::Mode>(
        &self,
        lane: Physical<'d, ID>,
        target: ready::Target<'d>,
        state: &mut Token<'d>,
    ) {
        if let Some((waiting, stock)) = self.headers_for::<M>() {
            waiting.cancel(lane, target, state, stock);
        }
    }

    pub(in crate::network::listener) fn cancel_wait<M: exec::Mode>(
        &self,
        lane: Physical<'d, ID>,
        target: ready::Target<'d>,
        state: &mut Token<'d>,
    ) -> ControlFlow<()> {
        let direct = self.cancel_body(lane, target, state);
        self.cancel_head::<M>(lane, target, state);
        direct
    }

    pub(in crate::network::listener) fn unqueued<M: exec::Mode>(
        &self,
        cause: Deferred,
        physical: Physical<'d, ID>,
        target: ready::Target<'d>,
        lane: Row<'_, <credit::Ready<'d> as credit::Access<'d>>::Book, Ends>,
        (token, state): &mut (region::Token<region::Identity<'d>>, Token<'d>),
    ) -> Option<write::Deferred> {
        let wait = match cause {
            Deferred::Absent => {
                self.cancel_head::<M>(physical, target, state);
                None
            }
            Deferred::Busy => match self.cancel_wait::<M>(physical, target, state) {
                ControlFlow::Continue(()) => Some(write::Deferred::OrderedDrain),
                ControlFlow::Break(()) => None,
            },
            Deferred::Capacity => Some(write::Deferred::Capacity),
        };
        lane.cancel(token);
        wait
    }

    pub(in crate::network::listener) fn select<'a, 'w, W: wire::Spec + 'w + 'd, M: exec::Mode>(
        &self,
        source: &direct::Open<'_, 'w, 'd, ID, W, N>,
        flow: flow::Flow,
        homes: &'a mut state::Homes<'d, ID, B, K>,
        state: &mut Token<'d>,
    ) -> Selection<'a, 'd, ID, B, K>
    where
        'd: 'w,
    {
        if flow != flow::Flow::Clear {
            let (key, target) = source.route();
            return Err((Deferred::Busy, key.physical(), target));
        }
        let (entry, stage) = homes.slots(&self.direct);
        let vacant = match entry {
            ControlFlow::Break(home) => {
                if let Some((waiting, stock)) = self.headers_for::<M>() {
                    let (key, target) = source.route();
                    waiting.cancel(key.physical(), target, state, stock);
                }
                return Ok(state::Held { home, stage });
            }
            ControlFlow::Continue(vacant) => vacant,
        };
        let (key, target) = source.route();
        let physical = key.physical();
        let (recycle::Storage::Pooled(stock), Some(waiting)) = (&self.direct, &self.waiting) else {
            return Err((Deferred::Absent, physical, target));
        };
        self.cancel_head::<M>(physical, target, state);
        let slot = waiting.claim(physical, target, state, stock).ok_or((
            Deferred::Capacity,
            physical,
            target,
        ))?;
        Ok(state::Held {
            home: vacant.insert(Either::Right(slot)),
            stage,
        })
    }

    pub(in crate::network::listener) fn cancel_body(
        &self,
        lane: Physical<'d, ID>,
        target: ready::Target<'d>,
        state: &mut Token<'d>,
    ) -> ControlFlow<()> {
        match &self.direct {
            recycle::Storage::Absent(_) => return ControlFlow::Break(()),
            recycle::Storage::Pooled(stock) => {
                if let Some(waiting) = &self.waiting {
                    waiting.cancel(lane, target, state, stock);
                }
            }
            recycle::Storage::Fixed(_) | recycle::Storage::Full(_) => {}
        }
        ControlFlow::Continue(())
    }

    pub(in crate::network::listener) fn unbind(
        &self,
        home: slot::Occupied<'_, listener::Home<'d, ID, B, K>, (), slot::Tagged>,
        state: &mut Token<'d>,
    ) {
        let (value, vacant) = home.take();
        let restored = match value {
            Either::Left(ticket) => Some(Either::Left(ticket)),
            Either::Right(home) => self.release(memory::DirectSlot(home), state),
        };
        if let Some(restored) = restored {
            vacant.insert(restored);
        }
    }

    pub(in crate::network::listener) fn release(
        &self,
        slot: memory::DirectSlot<'d, ID, B, K>,
        state: &mut Token<'d>,
    ) -> Option<listener::Home<'d, ID, B, K>> {
        match &self.direct {
            recycle::Storage::Fixed(_) => Some(Either::Right(slot.0)),
            recycle::Storage::Full(stock) => Some(Either::Left(stock.recycle(slot.0))),
            recycle::Storage::Pooled(stock) => {
                let Some(waiting) = &self.waiting else {
                    unreachable!("permits")
                };
                waiting.release(slot.0, state, stock);
                None
            }
            recycle::Storage::Absent(_) => unreachable!("home"),
        }
    }

    pub(in crate::network::listener) fn retire(
        &mut self,
        slot: memory::DirectSlot<'d, ID, B, K, recycle::Live>,
        home: &mut Option<listener::Home<'d, ID, B, K>>,
        state: &mut Token<'d>,
    ) -> listener::Body<'_, B, K> {
        let (vacant, body) = slot.0.retire(&self.direct);
        *home = self.release(memory::DirectSlot(vacant), state);
        body
    }

    pub(in crate::network::listener) fn reject(
        &mut self,
        slot: memory::DirectSlot<'d, ID, B, K, recycle::Staged>,
        home: slot::Vacant<'_, listener::Home<'d, ID, B, K>, (), slot::Tagged>,
        state: &mut Token<'d>,
    ) -> slot::Occupied<'_, B> {
        let (vacant, body) = slot.0.reject(&self.direct);
        if let Some(restored) = self.release(memory::DirectSlot(vacant), state) {
            home.insert(restored);
        }
        body
    }
}

pub(in crate::network::listener) enum Deferred {
    Absent,
    Busy,
    Capacity,
}

pub(in crate::network::listener) struct Headers<'d, ID: Identity> {
    slots: recycle::Storage<'d, Tag<ID>, (), Field<'d, ID>>,
    token: region::Token<HeaderId<'d, ID>>,
}

impl<'d, ID: Identity> Headers<'d, ID> {
    pub(super) fn try_new(
        count: Option<NonZero<u32>>,
        seed: region::Seed<'d, Tag<ID>>,
    ) -> Result<Self, alloc::Error> {
        let (slots, token) = seed.split();
        Ok(Self {
            slots: match count {
                Some(n) => recycle::Storage::try_new(capacity::Count::new(n.get()), slots)?,
                None => recycle::Storage::absent(slots),
            },
            token: token.token(),
        })
    }
}

pub(in crate::network::listener) struct Gate<'d, ID: Identity> {
    waiting: Option<Waiting<'d, ID, Prefix<'d, ID, ()>>>,
    store: Headers<'d, ID>,
}

impl<'d, ID: Identity> Gate<'d, ID> {
    fn available(&self) -> Option<Available<'_, 'd, ID>> {
        let recycle::Storage::Pooled(stock) = &self.store.slots else {
            return None;
        };
        Some((self.waiting.as_ref()?, stock))
    }

    pub(in crate::network::listener) fn stage(
        &mut self,
        home: Prefix<'d, ID, ()>,
    ) -> Prefix<'d, ID> {
        home.stage(
            &mut self.store.slots,
            self.store.token.bind(listener::Inline::default()),
        )
    }

    pub(in crate::network::listener) fn view<'a>(
        &'a self,
        home: &'a Prefix<'d, ID>,
    ) -> &'a listener::Inline {
        self.store.token.borrow(home.get(&self.store.slots))
    }

    pub(in crate::network::listener) fn get_mut<'a>(
        &'a mut self,
        home: &'a mut Prefix<'d, ID>,
    ) -> &'a mut listener::Inline {
        self.store.token.borrow_mut(home.get(&self.store.slots))
    }

    pub(in crate::network::listener) fn wake(&self, header: Prefix<'d, ID>, state: &mut Token<'d>) {
        let Some((waiting, stock)) = self.available() else {
            unreachable!("headers")
        };
        waiting.release(header.clear(&self.store.slots), state, stock);
    }
}

impl<'d, ID: Identity, B: data::Payload<'d>, K: Copy>
    send::Resume<'d, listener::Payload<'d, ID, B, K>> for Gate<'d, ID>
{
    fn resume<'a>(
        &'a self,
        item: &'a listener::Payload<'d, ID, B, K>,
        offset: data::Offset,
    ) -> Option<impl buffer::raw::Scatter<'a>> {
        match item.source() {
            Either::Left(home) => self
                .view(home)
                .as_ref()
                .get(offset.get()..)
                .map(Either::Left),
            Either::Right(body) => body.resume(offset).map(Either::Right),
        }
    }
}

pub(in crate::network::listener) struct Waiting<'d, ID: Identity, T> {
    permits: network::Shared<'d, ID, super::Permits<'d, T>>,
    owner: driver::Reference<'d>,
}

impl<'d, ID: Identity, P, H, B> Waiting<'d, ID, recycle::Home<'d, P, H, B>> {
    pub(in crate::network::listener) fn release(
        &self,
        slot: recycle::Home<'d, P, H, B>,
        state: &mut Token<'d>,
        stock: &recycle::Stock<'d, P, H, B, false>,
    ) {
        while let Some(head) = self.permits.get().front(state) {
            if self.owner.ready().try_activate(head.key()).is_ok() {
                head.park(slot);
                return;
            }
            head.discard();
        }
        stock.recycle(slot);
    }

    fn cancel(
        &self,
        lane: Physical<'d, ID>,
        target: ready::Target<'d>,
        state: &mut Token<'d>,
        stock: &recycle::Stock<'d, P, H, B, false>,
    ) {
        if let Some(slot) = self.permits.permit(lane, state).cancel(target.key()) {
            self.release(slot, state, stock);
        }
    }

    pub(in crate::network::listener) fn claim(
        &self,
        lane: Physical<'d, ID>,
        target: ready::Target<'d>,
        state: &mut Token<'d>,
        stock: &recycle::Stock<'d, P, H, B, false>,
    ) -> Option<recycle::Home<'d, P, H, B>> {
        let key = target.key();
        match self.permits.permit(lane, state).claim(key) {
            ControlFlow::Break(slot) => slot,
            ControlFlow::Continue(vacant) => {
                let slot = stock.take();
                if slot.is_none() {
                    vacant.arm(key);
                }
                slot
            }
        }
    }
}
