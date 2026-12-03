use std::{marker, mem, num::NonZero};

use dope_sys::table::{
    reclaim,
    reclaim::{Item, Kind},
    token::host,
};
use o3::{
    base::{marker::ThreadBound, num},
    mem::{Lease, Return, lease::Open},
};
use resident::{
    Entry, Phase, Side,
    retire::{Release, Retirement, Reuse},
};

use crate::{
    driver::{
        route,
        route::{indices, indices::SlotIndex},
    },
    io::fd::{Returned, domain, domain::resident, handles, identity},
};

const GENERATION_SHIFT: u32 = route::SLOT_BITS;
const RETIRE_BIT: u64 = 1 << (GENERATION_SHIFT + u32::BITS);
const SIDE_BIT: u64 = RETIRE_BIT << 1;
const RETIREMENT_MASK: u64 = RETIRE_BIT - 1;
const ITEM_MASK: u64 = RETIREMENT_MASK | SIDE_BIT;
const PRESENT_BIT: u64 = 1 << 63;

/// The last successful native accepted-close echo in this descriptor domain.
/// Physical slots and exhausted generations never reissue a completed identity.
#[derive(Clone, Copy, Eq, PartialEq)]
#[repr(transparent)]
pub(crate) struct Completed(Option<NonZero<u64>>);

impl Completed {
    pub(crate) const EMPTY: Self = Self(None);

    fn new(inner: &Retirement) -> Self {
        Self(NonZero::new(pack(inner) | PRESENT_BIT))
    }
}

#[must_use = "a pending descriptor transaction must be submitted or left queued"]
#[repr(transparent)]
pub struct Pending<'d>(u64, marker::PhantomData<fn(&'d ()) -> &'d ()>, ThreadBound);

#[must_use = "a classified close must be submitted or left queued"]
#[repr(transparent)]
pub struct Close<'d>(u64, marker::PhantomData<fn(&'d ()) -> &'d ()>, ThreadBound);

#[must_use = "a classified file-table retirement must be submitted or left queued"]
#[repr(transparent)]
pub struct Retire<'d>(u64, marker::PhantomData<fn(&'d ()) -> &'d ()>, ThreadBound);

#[must_use = "a submitted descriptor retirement must be recorded"]
#[repr(transparent)]
pub struct Flight<'d>(u64, marker::PhantomData<fn(&'d ()) -> &'d ()>, ThreadBound);

#[must_use = "a returned close echo must complete or retry its submitted retirement"]
pub(crate) struct Echo<'d> {
    inner: Lease<Retry<'d>, Open>,
}

struct Bound(u64);

struct Retry<'d>(View<'d>);

#[derive(Clone, Copy)]
#[repr(transparent)]
pub(crate) struct View<'a> {
    pub(super) domain: &'a domain::Domain,
    pub(super) thread: ThreadBound,
}

impl<'a> View<'a> {
    pub(crate) fn retire(&self, id: identity::Identity<'_>) {
        let release = Release::new(&self.domain.resident, id);
        let slot = id.slot();
        if !self.domain.accept.contains(SlotIndex::from(slot))
            && let Some(owner) = slot.owner()
        {
            let slot = handles::OutboundSlot::new(SlotIndex::from(slot), owner);
            domain::Closures::from(self.domain).direct(slot);
        }
        release.enqueue();
    }

    pub(crate) fn unopened(&self, id: identity::Identity<'_, handles::OutboundSlot>) {
        let release = Release::new(&self.domain.resident, id.physical());
        release.release();
        self.domain.release_slot(id.slot());
    }

    pub(crate) fn creating(&self, id: identity::Identity<'_, handles::OutboundSlot>) {
        let release = Release::new(&self.domain.resident, id.physical());
        match domain::Closures::from(self.domain).creating(id) {
            domain::Close::Submit => release.enqueue(),
            domain::Close::Settled => release.release(),
            domain::Close::Released => {
                release.release();
                self.domain.release_slot(id.slot());
            }
        }
    }

    /// An exhausted slot stays occupied in the native file table until reactor
    /// teardown; its quiescent, unleased entry cannot admit another owner or close.
    pub(crate) fn abandon(&self, accepted: handles::Accepted) -> handles::Reclaimed {
        let store = &self.domain.resident;
        let slot = handles::PhysicalSlot::from(accepted);
        let index = SlotIndex::from(slot);
        let entry = store.at(resident::Bound::slot(slot));
        if entry.is_exhausted() {
            entry.set_status(Phase::QUARANTINED, false);
            return handles::Reclaimed::Quarantined(slot);
        }
        entry.advance();
        entry.set_status(Phase::Pending, false);
        entry.queue(store, index);
        handles::Reclaimed::Queued(slot)
    }

    pub(crate) fn discard(&self, slot: handles::OutboundSlot) {
        match domain::Closures::from(self.domain).created(slot) {
            domain::Close::Submit => self.domain.resident.enqueue(slot.into()),
            domain::Close::Settled => {}
            domain::Close::Released => self.domain.release_slot(slot),
        }
    }

    pub(crate) fn has_pending(&self) -> bool {
        self.domain.resident.pending().is_some()
    }

    pub(crate) fn completed(&self) -> Completed {
        self.domain.closed.get()
    }

    fn class(&self, inner: &Retirement) -> handles::Retirement {
        let slot = handles::PhysicalSlot::from_index(inner.index());
        if self.domain.accept.contains(SlotIndex::from(slot)) {
            return handles::Retirement::Close;
        }
        let state = self.domain.resident.lifecycle(slot).get();
        if state.owner().is_some() {
            handles::Retirement::Close
        } else {
            handles::Retirement::Standalone
        }
    }
}

impl<'d> Pending<'d> {
    fn new(inner: Retirement, class: handles::Retirement) -> Self {
        let packed = pack(&inner)
            | if class == handles::Retirement::Standalone {
                RETIRE_BIT
            } else {
                0
            };
        Self(packed, marker::PhantomData, ThreadBound::NEW)
    }
}

impl<'d> From<Pending<'d>> for Kind<Close<'d>, Retire<'d>> {
    fn from(pending: Pending<'d>) -> Self {
        let raw = pending.0;
        if raw & RETIRE_BIT == 0 {
            Kind::Close(Close(raw, pending.1, pending.2))
        } else {
            Kind::Retire(Retire(raw & ITEM_MASK, pending.1, pending.2))
        }
    }
}

impl<'d> reclaim::Queue for View<'d> {
    type Pending = Pending<'d>;
    type Returned = Returned;
    type Echo = Echo<'d>;
    type Class = handles::Retirement;

    fn pending(&self) -> Option<Self::Pending> {
        let inner = self.domain.resident.pending()?;
        let class = self.class(&inner);
        Some(Pending::new(inner, class))
    }

    fn has_inflight(&self) -> bool {
        !self.domain.resident.inflight.get().is_empty()
    }

    fn bind(self, returned: Self::Returned) -> host::Closed<Self::Echo, Self::Class> {
        let raw = returned.0;
        if raw & !(ITEM_MASK | RETIRE_BIT) != 0 {
            return host::Closed::Missing;
        }
        let inner = unpack(raw & ITEM_MASK);
        let store = &self.domain.resident;
        let Some(entry) = store.entry(inner.index()) else {
            return host::Closed::Missing;
        };
        let meta = entry.words.meta().get();
        let expected = resident::INFLIGHT_MASK | side(inner.side());
        if meta & resident::RETIREMENT_MASK != expected
            || entry.generation.submitted() != inner.generation()
        {
            return host::Closed::Missing;
        }
        entry.words.meta().set(meta | resident::BOUND_MASK);
        let observed = if raw & RETIRE_BIT == 0 {
            handles::Retirement::Close
        } else {
            handles::Retirement::Standalone
        };
        let expected = self.class(&inner);
        let class = if matches!(expected, handles::Retirement::Standalone) {
            RETIRE_BIT
        } else {
            0
        };
        let echo = Echo {
            inner: Lease::open(Retry(self), Bound(pack(&inner) | class)),
        };
        if expected == observed {
            host::Closed::Ready(echo)
        } else {
            host::Closed::Class {
                echo,
                expected,
                observed,
            }
        }
    }
}

impl<'d> reclaim::View for View<'d> {
    type Slot = handles::PhysicalSlot;
    type Flight = Flight<'d>;
    type Close = Close<'d>;
    type Retire = Retire<'d>;

    fn submitted(&self, flight: Self::Flight) {
        let token = flight.into_inner();
        let store = &self.domain.resident;
        let entry = store.at(resident::Bound::retirement(&token));
        let link = (entry.words.identity().get() & resident::LINK_MASK) as u32;
        store.pending.commit(token.side(), link);
        store.inflight.set(store.inflight.get().submit());
        entry.generation.submit(token.generation());
        let meta = entry.words.meta().get() & !resident::RETIREMENT_MASK;
        entry
            .words
            .meta()
            .set(meta | resident::INFLIGHT_MASK | side(token.side()));
        entry.set_phase(Phase::InFlight);
    }

    fn commit(self, item: Kind<Self::Close, Self::Retire>) {
        let view = self;
        match item {
            Kind::Close(close) => {
                let inner = unpack(close.0);
                let slot = handles::PhysicalSlot::from_index(inner.index());
                let store = &view.domain.resident;
                let entry = store.at(resident::Bound::retirement(&inner));
                entry.commit(store, inner.side());
                if !view.domain.accept.contains(SlotIndex::from(slot)) {
                    domain::Closures::from(view.domain).complete(slot);
                }
            }
            Kind::Retire(retire) => {
                let (inner, solo) = retire.into_parts();
                let store = &view.domain.resident;
                let entry = store.at(resident::Bound::retirement(&inner));
                entry.commit(store, inner.side());
                if let Reuse::Reusable = reuse(&entry) {
                    domain::Outbound::from(view.domain).release_one(solo);
                }
            }
        }
    }
}

impl AsRef<u64> for Close<'_> {
    fn as_ref(&self) -> &u64 {
        &self.0
    }
}

impl<'d> Item for Close<'d> {
    type Slot = handles::PhysicalSlot;
    type Flight = Flight<'d>;

    fn slot(&self) -> Self::Slot {
        slot(self.0)
    }

    fn submit(self) -> Self::Flight {
        Flight(self.0, self.1, self.2)
    }
}

impl host::Retire for Retire<'_> {
    fn echo(&self) -> u64 {
        self.0 | RETIRE_BIT
    }
}

impl<'d> Item for Retire<'d> {
    type Slot = handles::PhysicalSlot;
    type Flight = Flight<'d>;

    fn slot(&self) -> Self::Slot {
        slot(self.0)
    }

    fn submit(self) -> Self::Flight {
        Flight(self.0, self.1, self.2)
    }
}

impl Retire<'_> {
    fn into_parts(self) -> (Retirement, domain::Solo) {
        let inner = unpack(self.0);
        let solo = domain::Solo(handles::PhysicalSlot::from_index(inner.index()));
        (inner, solo)
    }
}

impl Flight<'_> {
    fn into_inner(self) -> Retirement {
        unpack(self.0)
    }
}

impl host::Echo for Echo<'_> {
    fn complete(self) {
        let (Retry(view), Bound(raw)) = self.inner.into_parts();
        let inner = unpack(raw & ITEM_MASK);
        let slot = handles::PhysicalSlot::from_index(inner.index());
        if raw & RETIRE_BIT != 0 {
            let entry = view.domain.resident.consume(&inner);
            entry.settle();
            if let Reuse::Reusable = reuse(&entry) {
                domain::Outbound::from(view.domain).release_one(domain::Solo(slot));
            }
            return;
        }
        let accepted = view.domain.accept.contains(inner.index());
        if accepted {
            view.domain.closed.set(Completed::new(&inner));
        }
        let store = &view.domain.resident;
        let entry = store.consume(&inner);
        if is_current(&entry, inner.generation()) {
            entry.settle();
        }
        entry.promote(store, inner.index());
        if accepted {
            return;
        }
        domain::Closures::from(view.domain).complete(slot);
    }

    fn retry(self) {
        drop(self);
    }
}

impl Return for Retry<'_> {
    type Item = Bound;

    fn return_item(self, bound: Self::Item) {
        let inner = unpack(bound.0 & ITEM_MASK);
        let store = &self.0.domain.resident;
        let entry = store.consume(&inner);
        if is_current(&entry, inner.generation()) {
            entry.set_phase(Phase::Pending);
        }
        entry.promote(store, inner.index());
    }
}

fn pack(inner: &Retirement) -> u64 {
    let side = match inner.side() {
        resident::Side::Zero => 0,
        resident::Side::One => SIDE_BIT,
    };
    (u64::from(inner.generation().get()) << GENERATION_SHIFT)
        | u64::from(inner.index().raw())
        | side
}

fn unpack(raw: u64) -> Retirement {
    let side = if raw & SIDE_BIT == 0 {
        resident::Side::Zero
    } else {
        resident::Side::One
    };
    Retirement::new(
        indices::SlotIndex::from_field(raw),
        num::Generation::from_raw((raw >> GENERATION_SHIFT) as u32),
        side,
    )
}

fn slot(raw: u64) -> handles::PhysicalSlot {
    handles::PhysicalSlot::from_index(indices::SlotIndex::from_field(raw))
}

const _: () = {
    assert!(PRESENT_BIT & (ITEM_MASK | RETIRE_BIT) == 0);
    assert!(mem::size_of::<Completed>() == mem::size_of::<u64>());
    assert!(SIDE_BIT & (RETIREMENT_MASK | RETIRE_BIT) == 0);
    assert!(Returned(ITEM_MASK | RETIRE_BIT).0 == ITEM_MASK | RETIRE_BIT);
    assert!(mem::size_of::<Returned>() == mem::size_of::<u64>());
    assert!(mem::align_of::<Returned>() == mem::align_of::<u64>());
    assert!(mem::size_of::<Option<Returned>>() == mem::size_of::<Option<u64>>());
    assert!(mem::size_of::<Pending<'_>>() == mem::size_of::<u64>());
    assert!(mem::align_of::<Pending<'_>>() == mem::align_of::<u64>());
    assert!(mem::size_of::<Option<Pending<'_>>>() == mem::size_of::<Option<u64>>());
    assert!(mem::size_of::<Close<'_>>() == mem::size_of::<u64>());
    assert!(mem::size_of::<Retire<'_>>() == mem::size_of::<u64>());
    assert!(mem::size_of::<Kind<Close<'_>, Retire<'_>>>() == 2 * mem::size_of::<u64>());
    assert!(mem::size_of::<Flight<'_>>() == mem::size_of::<u64>());
    assert!(mem::size_of::<Echo<'_>>() == mem::size_of::<(View<'_>, Retirement)>());
    assert!(mem::size_of::<Option<Flight<'_>>>() == mem::size_of::<Option<u64>>());
    assert!(mem::size_of::<View<'_>>() == mem::size_of::<usize>());
};

fn side(side: Side) -> u64 {
    match side {
        Side::Zero => 0,
        Side::One => resident::SIDE_MASK,
    }
}

fn reuse(entry: &Entry<'_>) -> Reuse {
    if entry.is_exhausted() {
        Reuse::Exhausted
    } else {
        Reuse::Reusable
    }
}

fn is_current(entry: &Entry<'_>, epoch: num::Generation) -> bool {
    if !entry.phase().is_inflight() {
        return false;
    }
    if entry.has_lease() {
        entry.generation.get() == epoch
    } else {
        entry.retired() == Some(epoch)
    }
}
