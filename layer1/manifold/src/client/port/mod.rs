use std::{marker, mem, mem::MaybeUninit, num, ops::ControlFlow, ptr};

use dope_core::driver::{
    route::{Identity, KeyTag},
    schedule::{app, ready},
};
use dope_core::io::socket;
use dope_net::link::egress::{
    Charge, Config, Credit, Entries, Geometry, Rejection, Resident, data, lane,
};
use o3::{
    alloc,
    base::{Either, cell::region},
    depot,
    mem::{Rejected, quota, slot},
};

use crate::client::{app::request, attempt, close, conn};
use crate::network::conn::egress::{
    metadata::{arena, pool::store::index::Index},
    reserve::error::Capacity,
};
use crate::network::conn::{
    egress::{self, credit, metadata},
    identity::Identity as _,
};

pub mod batch;
pub mod error;
mod sender;
mod state;

pub use sender::Sender;

/// A connector-side request port bound to one exact driver route.
///
/// A connection from another route cannot enter this port.
pub struct Port<'d, B, ID: Identity = KeyTag<0>, K: Copy = ()> {
    arena: arena::Arena<'d, B, K, state::Entry<'d, conn::Id<'d, ID>>>,
}

/// Construction-time retained staging policy for one payload type.
pub struct Plan<B> {
    lanes: lane::LaneCount,
    retained: Config,
    payload: marker::PhantomData<fn(B) -> B>,
}

impl<B> Clone for Plan<B> {
    fn clone(&self) -> Self {
        *self
    }
}

impl<B> Copy for Plan<B> {}

impl<B> Plan<B> {
    pub const fn new(lanes: usize, retained: Config) -> Result<Self, error::Plan> {
        let Some(lanes) = num::NonZero::<usize>::new(lanes) else {
            return Err(error::Plan::Lanes {
                actual: 0,
                minimum: 1,
                maximum: lane::Count::MAXIMUM,
            });
        };
        let lanes = match lane::LaneCount::try_new(lanes) {
            Ok(lanes) => lanes,
            Err(cause) => {
                return Err(error::Plan::Lanes {
                    actual: cause.actual().get(),
                    minimum: 1,
                    maximum: lane::Count::MAXIMUM,
                });
            }
        };
        if retained.entries().is_empty() {
            return Err(error::Plan::Entries {
                actual: 0,
                minimum: 1,
            });
        }
        Ok(Self {
            lanes,
            retained,
            payload: marker::PhantomData,
        })
    }

    /// Builds a runtime-lane plan from already proven shared capacity.
    pub fn from_shared(
        lanes: num::NonZero<usize>,
        entries: num::NonZero<u32>,
        bytes: u32,
    ) -> Result<Self, lane::Count> {
        let lanes = lane::LaneCount::try_new(lanes)?;
        Ok(Self {
            lanes,
            retained: Config::shared(Credit::new(
                Entries::new(entries.get()),
                Resident::new(bytes),
            )),
            payload: marker::PhantomData,
        })
    }

    /// Builds a shared retained arena with one entry per compile-time lane.
    pub fn shared<const LANES: usize>(bytes: u32) -> Self {
        let lanes = lane::LaneCount::fixed::<LANES>();
        Self {
            lanes,
            retained: Config::shared(Credit::new(
                Entries::new(LANES as u32),
                Resident::new(bytes),
            )),
            payload: marker::PhantomData,
        }
    }

    pub fn prepare<'d, ID: Identity>(
        self,
        token: &region::Token<region::Identity<'d>>,
    ) -> Result<Port<'d, B, ID>, alloc::Error>
    where
        B: data::raw::Payload<'d>,
    {
        let store = arena::Store::try_lanes(self.retained, self.lanes)?;
        Port::try_new(store, token)
    }

    pub const fn capacity(&self) -> lane::LaneCount {
        self.lanes
    }

    pub const fn retained(&self) -> Config {
        self.retained
    }
}

impl<'d, B: data::raw::Payload<'d>, ID: Identity, K: Copy> Port<'d, B, ID, K> {
    pub fn is_active(&self, conn: conn::Id<'d, ID>) -> bool {
        self.entry(conn).is_some()
    }

    pub fn pending(&self, conn: conn::Id<'d, ID>) -> Option<egress::Pending> {
        let (slot, _) = self.entry(conn)?;
        Some(
            if !slot.queue().is_empty() || matches!(slot.state().signal(), state::Signal::Shutdown)
            {
                egress::Pending::Present
            } else {
                egress::Pending::Absent
            },
        )
    }

    fn entry(
        &self,
        conn: conn::Id<'d, ID>,
    ) -> Option<(
        arena::Slot<'_, 'd, B, K, state::Entry<'d, conn::Id<'d, ID>>>,
        state::Transaction<conn::Id<'d, ID>>,
    )> {
        let slot = self.arena.get(lane::Lane::from_slot(conn.slot()))?;
        let proof = slot.state().transaction(conn)?;
        Some((slot, proof))
    }

    pub fn try_new(
        store: arena::Store<'d>,
        token: &region::Token<region::Identity<'d>>,
    ) -> Result<Self, alloc::Error> {
        Ok(Self {
            arena: arena::Arena::try_new(token, store)?,
        })
    }

    pub fn capacity(&self) -> lane::LaneCount {
        self.arena.len()
    }

    /// Exact retained-credit policy encoded by the live arena.
    pub fn config(&self) -> Config {
        self.arena.config()
    }

    /// Applies port admission to the engine-owned activation.
    pub fn try_activate<R>(
        &self,
        active: &conn::Activation<'_, 'd, ID, R>,
    ) -> Result<(), error::Open> {
        let conn = active.connection();
        let Some(slot) = self.arena.get(lane::Lane::from_slot(conn.slot())) else {
            return Err(error::Open::Unknown);
        };
        slot.state().try_activate(conn, active.ready())
    }

    pub fn try_enqueue(
        &self,
        token: &mut region::Token<region::Identity<'d>>,
        conn: conn::Id<'d, ID>,
        body: B,
        tag: K,
    ) -> Result<(), Rejected<B, error::Write>> {
        let charge = Charge::of(&body);
        let Some(slot) = self.arena.get(lane::Lane::from_slot(conn.slot())) else {
            return Err(Rejected::new(body, error::Write::Unknown));
        };
        let entry = slot.state();
        let Some(proof) = entry.writable(conn) else {
            return Err(Rejected::new(body, error::Write::Inactive));
        };
        let geometry = match charge.try_geometry() {
            Ok(geometry) => geometry,
            Err(cause) => return Err(Rejected::new(body, error::Write::Rejected(cause.into()))),
        };
        let queue = slot.queue();
        let amount = credit::Amount::new(Entries::new(1), geometry.resident());
        if !credit::Lane::new(queue).account().fits(amount) {
            return Err(Rejected::new(
                body,
                error::Write::Rejected(Rejection::LaneCapacity { charge }),
            ));
        }
        let index = match queue.try_one(token, geometry) {
            Ok(index) => index,
            Err(cause) => {
                return Err(Rejected::new(
                    body,
                    error::Write::Rejected(Rejection::Capacity { charge, cause }),
                ));
            }
        };
        let cell = token.borrow_mut(&queue.pool.store.node(index).cell);
        cell.value.write((body, MaybeUninit::new(tag)));
        unsafe { queue.publish(token, index, geometry, Resident::ZERO) };
        entry.mark_ready(proof);
        Ok(())
    }

    /// Retires this generation; full close supersedes write-half shutdown.
    pub fn close(&self, conn: conn::Id<'d, ID>, rule: close::Directive) {
        let Some(slot) = self.arena.get(lane::Lane::from_slot(conn.slot())) else {
            return;
        };
        slot.state().close(conn, rule);
    }

    /// Consumes this generation's pending close independently of payload draining.
    pub fn take_close(&self, conn: conn::Id<'d, ID>) -> Option<close::Directive> {
        self.arena
            .get(lane::Lane::from_slot(conn.slot()))?
            .state()
            .take_close(conn)
    }

    /// Orders write-half shutdown after all payloads already admitted for this
    /// exact connection generation.
    pub fn finish_write(&self, conn: conn::Id<'d, ID>) -> Result<(), error::Shutdown> {
        let Some(slot) = self.arena.get(lane::Lane::from_slot(conn.slot())) else {
            return Err(error::Shutdown::Unknown);
        };
        slot.state().shutdown(conn)
    }

    pub fn retire<'entry, 'token, 'turn>(
        &'entry self,
        conn: conn::Id<'d, ID>,
        work: app::Work<'turn, 'd>,
        token: &'token mut region::Token<region::Identity<'d>>,
    ) -> ControlFlow<egress::Cleared, Drain<'entry, 'token, 'turn, 'd, B, ID, K>> {
        let Some(slot) = self.arena.get(lane::Lane::from_slot(conn.slot())) else {
            return ControlFlow::Break(egress::Cleared::Done);
        };
        let entry = slot.state();
        match entry.state.get() {
            state::State::Publishing => {
                // SAFETY: Publishing retains the initialized publication.
                let live = unsafe { state::raw::publication(entry) }.connection;
                if live != conn {
                    return ControlFlow::Break(egress::Cleared::Done);
                }
                if entry.write.get().is_open() {
                    entry.write.set(state::WriteState::Sealed);
                }
                return ControlFlow::Break(egress::Cleared::Retry);
            }
            state::State::Active | state::State::Suspended => {
                // SAFETY: both states retain the initialized publication.
                let live = unsafe { state::raw::publication(entry) }.connection;
                if live != conn {
                    return ControlFlow::Break(egress::Cleared::Done);
                }
                if !matches!(entry.write.get(), state::WriteState::Close(_)) {
                    entry.write.set(state::WriteState::Sealed);
                }
                let _ = entry.advance();
                entry.state.set(state::State::Draining);
            }
            state::State::Draining => {
                // SAFETY: Draining retains the initialized publication.
                let live = unsafe { state::raw::publication(entry) }.connection;
                if live != conn {
                    return ControlFlow::Break(egress::Cleared::Done);
                }
            }
            state::State::Idle | state::State::Retired => {
                return ControlFlow::Break(egress::Cleared::Done);
            }
        }
        ControlFlow::Continue(Drain { slot, token, work })
    }
}

impl<'d, B: data::raw::Payload<'d>, ID: Identity> Port<'d, B, ID> {
    pub fn sender(&self, conn: conn::Id<'d, ID>) -> Option<Sender<'_, 'd, B, ID>> {
        let (slot, proof) = self.entry(conn)?;
        Some(Sender::new(slot, proof))
    }

    pub fn drain_ready<'entry, 'turn>(
        &'entry self,
        requests: &mut request::Requests<'_, 'turn, 'd, B, ID>,
    ) -> Option<Sender<'entry, 'd, B, ID>> {
        let (slot, proof) = {
            let mut pause = Pause::try_new(self, requests)?;
            if pause.advance().is_break() {
                return None;
            }
            while pause.advance().is_continue() {}
            (pause.slot, pause.transaction)
        };
        Some(Sender::new(slot, proof))
    }
}

pub struct Pause<
    'entry,
    'view,
    'token,
    'turn,
    'd,
    B: data::raw::Payload<'d>,
    ID: Identity,
    K: Copy = (),
> {
    slot: arena::Slot<'entry, 'd, B, K, state::Entry<'d, conn::Id<'d, ID>>>,
    transaction: state::Transaction<conn::Id<'d, ID>>,
    drain: &'view mut request::Requests<'token, 'turn, 'd, B, ID>,
}

pub struct Head<
    'head,
    'entry,
    'view,
    'token,
    'turn,
    'd,
    B: data::raw::Payload<'d>,
    ID: Identity,
    K: Copy,
> {
    source: &'head mut Pause<'entry, 'view, 'token, 'turn, 'd, B, ID, K>,
    index: Index<'d>,
    permit: app::Permit<'turn, 'd>,
}

impl<'entry, 'view, 'token, 'turn, 'd, B: data::raw::Payload<'d>, ID: Identity, K: Copy>
    Pause<'entry, 'view, 'token, 'turn, 'd, B, ID, K>
{
    pub fn try_new(
        port: &'entry Port<'d, B, ID, K>,
        requests: &'view mut request::Requests<'token, 'turn, 'd, B, ID>,
    ) -> Option<Self> {
        let (slot, proof) = port.entry(requests.connection())?;
        match slot.state().suspend(proof) {
            state::Suspension::Suspended => Some(Self {
                slot,
                transaction: proof,
                drain: requests,
            }),
            state::Suspension::Stale => None,
        }
    }

    pub fn head(&mut self) -> Option<(K, Head<'_, 'entry, 'view, 'token, 'turn, 'd, B, ID, K>)> {
        let index = self.slot.queue().state().links.head()?;
        let permit = self.drain.permit()?;
        let node = self.slot.queue().pool.store.node(index);
        let cell = self.drain.region.borrow(&node.cell);
        let tag = unsafe { cell.value.assume_init_ref().1.assume_init() };
        Some((
            tag,
            Head {
                source: self,
                index,
                permit,
            },
        ))
    }

    fn advance_head(&mut self, head: Index<'d>, permit: app::Permit<'turn, 'd>) -> ControlFlow<()> {
        let source = self.slot.queue();
        let node = source.pool.store.node(head);
        let geometry = {
            let cell = self.drain.region.borrow(&node.cell);
            let stored = unsafe { cell.entry.assume_init_ref() };
            Geometry::new(stored.total, stored.resident)
        };
        let index = match self.drain.reserve(permit, geometry) {
            Ok(index) => index,
            Err(request::Capacity::Waiting) => return ControlFlow::Break(()),
            Err(request::Capacity::Rejected(cause)) => {
                self.drain
                    .close(close::Directive::cut_retry(close::Reason::Egress(cause)));
                return ControlFlow::Break(());
            }
        };
        let value = {
            let cell = self.drain.region.borrow_mut(&node.cell);
            cell.occupied = false;
            unsafe { depot::raw::EndsPop::advance(&source.state().links, cell.next) };
            unsafe { cell.value.assume_init_read().0 }
        };
        self.drain
            .queue
            .commit(self.drain.region, index, value, geometry, Resident::ZERO);
        node.release_detached(
            source,
            head,
            credit::Lane::new(source).account(),
            self.drain.region,
        );
        ControlFlow::Continue(())
    }
}

impl<'turn, 'd, B: data::raw::Payload<'d>, ID: Identity> Pause<'_, '_, '_, 'turn, 'd, B, ID> {
    pub fn advance(&mut self) -> ControlFlow<()> {
        if !self.slot.state().is_suspended(self.transaction) {
            return ControlFlow::Break(());
        }
        let Some(head) = self.slot.queue().state().links.head() else {
            return ControlFlow::Break(());
        };
        let Some(permit) = self.drain.permit() else {
            return ControlFlow::Break(());
        };
        self.advance_head(head, permit)
    }
}

impl<'d, B: data::raw::Payload<'d>, ID: Identity, K: Copy> Head<'_, '_, '_, '_, '_, 'd, B, ID, K> {
    pub fn region(&mut self) -> &mut region::Token<region::Identity<'d>> {
        self.source.drain.region
    }

    pub fn advance(self) -> ControlFlow<()> {
        let Self {
            source,
            index,
            permit,
        } = self;
        if !source.slot.state().is_suspended(source.transaction) {
            return ControlFlow::Break(());
        }
        source.advance_head(index, permit)
    }

    pub fn discard(self) -> ControlFlow<()> {
        let Self {
            source,
            index,
            permit: _permit,
        } = self;
        if !source.slot.state().is_suspended(source.transaction) {
            return ControlFlow::Break(());
        }
        let queue = source.slot.queue();
        let node = queue.pool.store.node(index);
        {
            let cell = source.drain.region.borrow_mut(&node.cell);
            cell.occupied = false;
            unsafe { depot::raw::EndsPop::advance(&queue.state().links, cell.next) };
        }
        node.release_detached(
            queue,
            index,
            credit::Lane::new(queue).account(),
            source.drain.region,
        );
        unsafe {
            source
                .drain
                .region
                .borrow_mut(&node.cell)
                .value
                .assume_init_drop()
        };
        ControlFlow::Continue(())
    }
}

impl<'d, B: data::raw::Payload<'d>, ID: Identity, K: Copy> Drop
    for Pause<'_, '_, '_, '_, 'd, B, ID, K>
{
    fn drop(&mut self) {
        let entry = self.slot.state();
        entry.restore(self.transaction);
        if self.slot.queue().is_empty()
            && matches!(entry.take_signal(self.transaction), state::Signal::Shutdown)
        {
            self.drain.finish_write();
        }
    }
}

pub struct Slot<'a, 'token, 'd, B, ID: Identity, K: Copy = ()> {
    queue: metadata::Queue<'a, 'd, B, K>,
    index: Index<'d>,
    token: &'token mut region::Token<region::Identity<'d>>,
    entry: &'a state::Entry<'d, conn::Id<'d, ID>>,
}

impl<'a, 'token, 'd, B, ID: Identity, K: Copy> Slot<'a, 'token, 'd, B, ID, K> {
    pub fn try_new<'out>(
        port: &'a Port<'d, B, ID, K>,
        token: &'token mut region::Token<region::Identity<'d>>,
        conn: conn::Id<'d, ID>,
        body: B,
        tag: K,
        mut output: slot::raw::Vacant<'out, Self>,
    ) -> Result<Result<slot::Occupied<'out, Self>, B>, Rejected<B, error::Write>>
    where
        B: data::raw::Payload<'d>,
    {
        let Some(entry) = port.arena.get(lane::Lane::from_slot(conn.slot())) else {
            return Err(Rejected::new(body, error::Write::Unknown));
        };
        let Some(proof) = entry.state().writable(conn) else {
            return Err(Rejected::new(body, error::Write::Inactive));
        };
        let charge = Charge::of(&body);
        let geometry = match charge.try_geometry() {
            Ok(geometry) => geometry,
            Err(cause) => return Err(Rejected::new(body, error::Write::Rejected(cause.into()))),
        };
        let queue = entry.queue();
        let index = match queue.try_one(token, geometry) {
            Ok(index) => index,
            Err(cause) => {
                return Err(Rejected::new(
                    body,
                    error::Write::Rejected(Rejection::Capacity { charge, cause }),
                ));
            }
        };
        let node = queue.pool.store.node(index);
        let cell = token.borrow_mut(&node.cell);
        cell.value.write((body, MaybeUninit::new(tag)));
        unsafe { cell.initialize(geometry, queue.lane) };
        if entry.state().begin(proof).is_none() {
            let (body, _) = unsafe { token.borrow_mut(&node.cell).value.assume_init_read() };
            node.release_detached(queue, index, credit::Lane::new(queue).account(), token);
            return Ok(Err(body));
        }
        let pointer = output.get_mut().as_mut_ptr();
        // SAFETY: this exclusive vacant place has no destructor. All fields are
        // initialized without an intervening fallible operation or external call.
        unsafe {
            ptr::addr_of_mut!((*pointer).queue).write(queue);
            ptr::addr_of_mut!((*pointer).index).write(index);
            ptr::addr_of_mut!((*pointer).token).write(token);
            ptr::addr_of_mut!((*pointer).entry).write(entry.state());
        }
        // SAFETY: the complete Slot now owns this node and its Publishing transition.
        Ok(Ok(unsafe { output.assume_init() }))
    }

    pub fn token(&mut self) -> &mut region::Token<region::Identity<'d>> {
        self.token
    }

    /// The reserved node is unlinked and owned by this slot until publication.
    pub fn parts(&mut self) -> (&B, &mut region::Token<region::Identity<'d>>) {
        let node = self.queue.pool.store.node(self.index);
        let body = {
            let cell = self.token.borrow(&node.cell);
            ptr::from_ref(unsafe { &cell.value.assume_init_ref().0 })
        };
        (unsafe { &*body }, &mut *self.token)
    }

    pub fn publish(slot: slot::Occupied<'_, Self>) {
        let mut backing = slot.into_uninit();
        // SAFETY: the consumed owner leaves this initialized Slot at its original address.
        let slot = unsafe { backing.get_mut().assume_init_mut() };
        slot.queue.append(slot.token, slot.index);
        slot.finish();
    }

    fn finish(&self) {
        // SAFETY: this Slot holds Publishing, which prevents entry reactivation.
        let ready = unsafe { state::raw::publication(self.entry) }.ready;
        self.entry.state.set(state::State::Active);
        ready.wake();
    }
}

impl<B, ID: Identity, K: Copy> Drop for Slot<'_, '_, '_, B, ID, K> {
    fn drop(&mut self) {
        let node = self.queue.pool.store.node(self.index);
        node.release_detached(
            self.queue,
            self.index,
            credit::Lane::new(self.queue).account(),
            self.token,
        );
        self.finish();
        unsafe { self.token.borrow_mut(&node.cell).value.assume_init_drop() };
    }
}

pub struct Drain<'entry, 'token, 'turn, 'd, B, ID: Identity, K: Copy = ()> {
    slot: arena::Slot<'entry, 'd, B, K, state::Entry<'d, conn::Id<'d, ID>>>,
    token: &'token mut region::Token<region::Identity<'d>>,
    work: app::Work<'turn, 'd>,
}

impl<B, ID: Identity, K: Copy> Drain<'_, '_, '_, '_, B, ID, K> {
    pub fn take(&mut self) -> quota::Admission<slot::Occupied<'_, B>> {
        let Some(work) = self.work.lease() else {
            return quota::Admission::Exhausted;
        };
        let queue = self.slot.queue();
        let links = &queue.state().links;
        let Some(index) = links.head() else {
            drop(work);
            return quota::Admission::Empty;
        };
        let _permit = work.commit();
        let node = queue.pool.store.node(index);
        {
            let cell = self.token.borrow_mut(&node.cell);
            cell.occupied = false;
            unsafe { depot::raw::EndsPop::advance(links, cell.next) };
        }
        node.release_detached(queue, index, credit::Lane::new(queue).account(), self.token);
        let cell = self.token.borrow_mut(&node.cell);
        let value = unsafe { &mut cell.value.assume_init_mut().0 };
        let backing = unsafe { &mut *ptr::from_mut(value).cast::<MaybeUninit<B>>() };
        quota::Admission::Item(unsafe { slot::raw::Vacant::new(backing).assume_init() })
    }

    pub fn finish(self) -> egress::Cleared {
        if self.slot.queue().is_empty() {
            self.slot.state().state.set(state::State::Retired);
            egress::Cleared::Done
        } else {
            egress::Cleared::Retry
        }
    }
}

impl<'d, L: data::raw::Payload<'d>, R: data::raw::Payload<'d>, ID: Identity>
    Port<'d, Either<L, R>, ID>
{
    pub fn try_left(
        &self,
        token: &mut region::Token<region::Identity<'d>>,
        conn: conn::Id<'d, ID>,
        load: egress::NonEmpty<L>,
    ) -> Result<(), error::Unsent<'d, L, ID>> {
        let Some(slot) = self.arena.get(lane::Lane::from_slot(conn.slot())) else {
            return Err(error::Unsent::Unknown {
                connection: conn,
                load,
            });
        };
        let entry = slot.state();
        let Some(proof) = entry.writable(conn) else {
            return Err(error::Unsent::Inactive {
                connection: conn,
                load,
            });
        };
        let queue = slot.queue();
        let geometry = load.geometry();
        let index = match queue.try_one(token, geometry) {
            Ok(index) => index,
            Err(cause) => {
                return Err(error::Unsent::Capacity {
                    connection: conn,
                    failure: Capacity { load, cause },
                });
            }
        };
        queue.commit(
            token,
            index,
            Either::Left(load.into_inner()),
            geometry,
            Resident::ZERO,
        );
        entry.mark_ready(proof);
        Ok(())
    }

    pub fn try_right(
        &self,
        token: &mut region::Token<region::Identity<'d>>,
        conn: conn::Id<'d, ID>,
        load: egress::NonEmpty<R>,
    ) -> Result<(), error::Unsent<'d, R, ID>> {
        let Some(slot) = self.arena.get(lane::Lane::from_slot(conn.slot())) else {
            return Err(error::Unsent::Unknown {
                connection: conn,
                load,
            });
        };
        let entry = slot.state();
        let Some(proof) = entry.writable(conn) else {
            return Err(error::Unsent::Inactive {
                connection: conn,
                load,
            });
        };
        let queue = slot.queue();
        let geometry = load.geometry();
        let index = match queue.try_one(token, geometry) {
            Ok(index) => index,
            Err(cause) => {
                return Err(error::Unsent::Capacity {
                    connection: conn,
                    failure: Capacity { load, cause },
                });
            }
        };
        queue.commit(
            token,
            index,
            Either::Right(load.into_inner()),
            geometry,
            Resident::ZERO,
        );
        entry.mark_ready(proof);
        Ok(())
    }
}

const _: () = {
    assert!(mem::size_of::<Result<(), error::Open>>() == mem::size_of::<error::Open>());
    assert!(
        mem::size_of::<conn::Activation<'_, 'static, KeyTag<0>>>()
            == mem::size_of::<attempt::Completion<'_, 'static, KeyTag<0>>>()
                + mem::size_of::<socket::View<'_>>()
                + mem::size_of::<conn::Lifetime<'static, KeyTag<0>>>()
                + mem::size_of::<ready::Target<'static>>()
    );
};
