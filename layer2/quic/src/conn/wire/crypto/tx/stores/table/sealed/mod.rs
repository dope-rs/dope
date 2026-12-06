use crate::conn::wire::crypto::tx::stores::table::{Entries, Occupied, Queue};
use crate::conn::wire::crypto::tx::stores::{Entry, Flight, Key};
use o3::depot::{
    self,
    index::Initialized,
    queue::{indexed::keyed, links},
};

pub(in crate::conn::wire::crypto::tx::stores::table) mod set;

pub(in crate::conn::wire::crypto::tx::stores::table) fn key(entry: &Occupied<'_>) -> Key {
    Key::new(entry.index(), entry.generation())
}

/// # Safety
/// The caller holds this exact initialized slot through the projection.
pub(in crate::conn::wire::crypto::tx::stores::table) unsafe fn read(
    entries: &Entries,
    index: links::Index,
) -> (Key, &Entry) {
    let (epoch, entry) =
        Entries::project(unsafe { depot::raw::Proof::<_, Initialized<()>>::new((entries, index)) });
    (Key::new(index, epoch), entry)
}

pub(in crate::conn::wire::crypto::tx::stores::table) unsafe fn occupied(
    entries: &mut Entries,
    index: links::Index,
) -> Occupied<'_> {
    Entries::project_mut(unsafe {
        depot::raw::Proof::<_, Initialized<()>>::new(((entries, ()), index))
    })
    .0
}

struct View<'a> {
    entries: &'a Entries,
    queue: &'a Queue,
}

// SAFETY: this view can only borrow an epoch queue and entries from the same Set.
unsafe impl depot::raw::KeySource<Flight> for View<'_> {
    type Key = Key;
    fn fifo(&self) -> &Queue {
        self.queue
    }
}

pub(in crate::conn::wire::crypto::tx::stores::table) struct Slot<'q, 'a, T = ()> {
    pub(in crate::conn::wire::crypto::tx::stores::table) entry: Occupied<'a>,
    pub(in crate::conn::wire::crypto::tx::stores::table) queue: &'q mut Queue,
    pub(in crate::conn::wire::crypto::tx::stores::table) target: T,
}

impl<T> Slot<'_, '_, T> {
    /// # Safety
    /// The original delivery owns this queue, the slot and its LINKED membership.
    pub(in crate::conn::wire::crypto::tx::stores::table) unsafe fn member<const LINKED: bool>(
        self,
    ) -> keyed::Slot<Self, Flight, LINKED> {
        keyed::Slot::from_source(unsafe { depot::raw::Proof::new(self) })
    }

    fn project(
        live: depot::raw::Proof<(&Self, links::Index), Initialized<Flight>>,
    ) -> (Key, &Entry) {
        let (slot, index) = live.into_inner();
        let (epoch, entry) = Occupied::project(unsafe {
            depot::raw::Proof::<_, Initialized<Flight>>::new((&slot.entry, index))
        });
        (Key::new(index, epoch), entry)
    }

    pub(in crate::conn::wire::crypto::tx::stores::table) fn successor(
        member: &keyed::Slot<Self, Flight>,
    ) -> Option<Key> {
        member.successor().map(|live| Self::project(live).0)
    }

    fn advance(member: &keyed::Slot<Self, Flight>, probe: &mut Option<Key>, key: Key) {
        if *probe == Some(key) {
            *probe = Self::successor(member);
        }
    }
}

// SAFETY: the occupied guard and queue retain this epoch's initialized entries and links.
unsafe impl<T> depot::raw::KeyOwner<Flight> for Slot<'_, '_, T> {
    type Key = Key;
    type Fifo = Queue;
    fn parts(&self) -> (Key, &keyed::Link<Key, Flight>) {
        (key(&self.entry), &self.entry.value().flight)
    }
    fn fifo(&self) -> &Queue {
        self.queue
    }
    fn link(
        live: depot::raw::Proof<(&Self, links::Index), Initialized<Flight>>,
    ) -> &keyed::Link<Key, Flight> {
        &Self::project(live).1.flight
    }
}

// SAFETY: routing changes the queue only after detachment and preserves the exclusive slot.
unsafe impl<'q, 'a> depot::raw::KeyRoute<Flight> for Slot<'q, 'a, &'q mut Queue> {
    type Target = Slot<'q, 'a>;
    unsafe fn route(self) -> Self::Target {
        Slot {
            entry: self.entry,
            queue: self.target,
            target: (),
        }
    }
}

// SAFETY: the consuming transition returns the same occupied guard when topology is settled.
unsafe impl<'a, T, const LINKED: bool> depot::raw::KeyFinish<LINKED, Flight> for Slot<'_, 'a, T> {
    type Output = Occupied<'a>;
    unsafe fn finish(self) -> Self::Output {
        self.entry
    }
}

const _: () = {
    assert!(size_of::<Entries>() == 24);
    assert!(size_of::<Occupied<'static>>() == 16);
    assert!(size_of::<Option<Occupied<'static>>>() == 16);
    assert!(size_of::<Slot<'static, 'static>>() == 24);
    assert!(size_of::<Slot<'static, 'static, &'static mut Queue>>() == 32);
    assert!(size_of::<View<'static>>() == 2 * size_of::<usize>());
};
