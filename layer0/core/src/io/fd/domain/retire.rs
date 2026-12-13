use std::{marker, mem, num::NonZero};

use dope_sys::table::{reclaim::Kind, token::host};
use o3::{
    base::{marker::ThreadBound, num},
    mem::{Lease, Return, lease::Open},
};
use resident::{
    Entry, Phase, Side,
    retire::{Release, Retirement},
};

use crate::{
    driver::{
        route,
        route::{indices, indices::SlotIndex},
    },
    io::fd::{
        Returned, domain,
        domain::{Outbound, resident},
        handles, identity,
    },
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
pub(crate) struct Pending<'d>(u64, marker::PhantomData<fn(&'d ()) -> &'d ()>, ThreadBound);

#[must_use = "a classified close must be submitted or left queued"]
#[repr(transparent)]
pub struct Close<'d>(u64, marker::PhantomData<fn(&'d ()) -> &'d ()>, ThreadBound);

#[must_use = "a classified file-table retirement must be submitted or left queued"]
#[repr(transparent)]
pub struct Retire<'d>(u64, marker::PhantomData<fn(&'d ()) -> &'d ()>, ThreadBound);

pub(crate) enum Closed<'d> {
    Ready(Echo<'d>),
    Missing,
    Class {
        echo: Echo<'d>,
        expected: handles::Retirement,
        observed: handles::Retirement,
    },
}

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

impl View<'_> {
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
        Outbound::from(self.domain).release_slot(id.slot());
    }

    pub(crate) fn creating(&self, id: identity::Identity<'_, handles::OutboundSlot>) {
        let release = Release::new(&self.domain.resident, id.physical());
        match domain::Closures::from(self.domain).creating(id) {
            domain::Close::Submit => release.enqueue(),
            domain::Close::Settled => release.release(),
            domain::Close::Released => {
                release.release();
                Outbound::from(self.domain).release_slot(id.slot());
            }
        }
    }

    /// An exhausted slot stays occupied in the native file table until reactor
    /// teardown; its quiescent, unleased entry cannot admit another owner or close.
    pub(crate) fn abandon(&self, accepted: handles::Accepted) -> handles::Reclaimed {
        let store = &self.domain.resident;
        let slot = handles::PhysicalSlot::from(accepted);
        let index = SlotIndex::from(slot);
        let entry = store.rows.at(slot);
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
            domain::Close::Released => Outbound::from(self.domain).release_slot(slot),
        }
    }

    pub(crate) fn has_pending(&self) -> bool {
        self.domain.resident.pending().is_some()
    }

    pub(crate) fn completed(&self) -> Completed {
        self.domain.closed.get()
    }

    fn class(&self, inner: &Retirement) -> handles::Retirement {
        let index = inner.index();
        if self.domain.accept.contains(index) {
            return handles::Retirement::Close;
        }
        let slot = handles::PhysicalSlot::from_index(index);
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

    pub(crate) fn into_parts(self) -> (SlotIndex, Kind<Close<'d>, Retire<'d>>) {
        let slot = SlotIndex::from_field(self.0);
        let item = if self.0 & RETIRE_BIT == 0 {
            Kind::Close(Close(self.0, self.1, self.2))
        } else {
            Kind::Retire(Retire(self.0 & ITEM_MASK, self.1, self.2))
        };
        (slot, item)
    }
}

impl<'d> View<'d> {
    pub(crate) fn pending(&self) -> Option<Pending<'d>> {
        let inner = self.domain.resident.pending()?;
        let class = self.class(&inner);
        Some(Pending::new(inner, class))
    }

    pub(crate) fn has_inflight(&self) -> bool {
        !self.domain.resident.inflight.get().is_empty()
    }

    pub(crate) fn bind(self, returned: Returned) -> Closed<'d> {
        let raw = returned.0;
        if raw & !(ITEM_MASK | RETIRE_BIT) != 0 {
            return Closed::Missing;
        }
        let inner = unpack(raw & ITEM_MASK);
        let store = &self.domain.resident;
        let Some(entry) = store.rows.get(inner.index()) else {
            return Closed::Missing;
        };
        let meta = entry.words.meta().get();
        let expected = resident::INFLIGHT_MASK | side(inner.side());
        if meta & resident::RETIREMENT_MASK != expected
            || entry.generation.submitted() != inner.generation()
        {
            return Closed::Missing;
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
            Closed::Ready(echo)
        } else {
            Closed::Class {
                echo,
                expected,
                observed,
            }
        }
    }

    fn dequeue(&self, token: &Retirement) -> Entry<'d> {
        let store = &self.domain.resident;
        let entry = store.rows.at(token);
        let link = (entry.words.identity().get() & resident::LINK_MASK) as u32;
        store.pending.commit(token.side(), link);
        entry
    }

    fn standalone(&self, entry: Entry<'_>, slot: handles::PhysicalSlot) {
        entry.settle();
        if !entry.is_exhausted() {
            Outbound::from(self.domain).release_one(domain::Solo(slot));
        }
    }

    pub(crate) fn commit(&self, retire: Retire<'d>) -> handles::PhysicalSlot {
        let token = unpack(retire.0);
        let slot = handles::PhysicalSlot::from_index(token.index());
        self.standalone(self.dequeue(&token), slot);
        slot
    }

    pub(crate) fn submitted(&self, pending: Kind<Close<'d>, Retire<'d>>) {
        let token = match pending {
            Kind::Close(Close(raw, ..)) | Kind::Retire(Retire(raw, ..)) => unpack(raw),
        };
        let entry = self.dequeue(&token);
        let store = &self.domain.resident;
        store.inflight.set(store.inflight.get().submit());
        entry.generation.submit(token.generation());
        let meta = entry.words.meta().get() & !resident::RETIREMENT_MASK;
        entry
            .words
            .meta()
            .set(meta | resident::INFLIGHT_MASK | side(token.side()));
        entry.set_phase(Phase::InFlight);
    }
}

impl AsRef<u64> for Close<'_> {
    fn as_ref(&self) -> &u64 {
        &self.0
    }
}

impl host::Retire for Retire<'_> {
    fn echo(&self) -> u64 {
        self.0 | RETIRE_BIT
    }
}

impl Echo<'_> {
    pub(crate) fn complete(self) -> handles::PhysicalSlot {
        let (Retry(view), Bound(raw)) = self.inner.into_parts();
        let inner = unpack(raw & ITEM_MASK);
        let slot = handles::PhysicalSlot::from_index(inner.index());
        if raw & RETIRE_BIT != 0 {
            let entry = view.domain.resident.consume(&inner);
            view.standalone(entry, slot);
            return slot;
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
        if !accepted {
            domain::Closures::from(view.domain).complete(slot);
        }
        slot
    }

    pub(crate) fn retry(self) {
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
    assert!(mem::size_of::<Echo<'_>>() == mem::size_of::<(View<'_>, Retirement)>());
    assert!(mem::size_of::<View<'_>>() == mem::size_of::<usize>());
};

fn side(side: Side) -> u64 {
    match side {
        Side::Zero => 0,
        Side::One => resident::SIDE_MASK,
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
