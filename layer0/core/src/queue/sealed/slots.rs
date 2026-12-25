use crate::queue::{self, sealed::rows};
use dope_sys::ring;
use o3::proof::region;
use std::marker;

/// room for `C` requests
///
/// ```compile_fail,E0599
/// use dope::queue;
///
/// fn close<'d>(slots: queue::Slots<'_, 'd, queue::One>, [one, two]: [queue::Slot<'d>; 2]) {
///     slots.close(one).close(two);
/// }
/// ```
pub struct Slots<'q, 'd, C> {
    entries: ring::raw::Entries<'q>,
    left: marker::PhantomData<(C, region::Sprout<'d, ()>)>,
}

/// the words of requests nobody waits for; they return only on failure
const OURS: u64 = !ring::raw::LENT;
/// of those that may fail, for what they are about has ended
const LOOSE: u64 = OURS - 1;

pub(super) struct Ask<'d, K>(ring::raw::Entry, marker::PhantomData<(&'d mut (), K)>);

impl<'d, K: rows::Kind> Ask<'d, K> {
    pub(super) fn new(args: K::Args<'d>, to: K::To<'d>) -> Self {
        Self(K::entry(args, to), marker::PhantomData)
    }
}

impl<'d> Ask<'d, queue::Now> {
    pub(super) fn haul(head: &'d libc::msghdr, slot: queue::Slot<'d>) -> Self {
        use crate::queue::{
            Haul,
            sealed::{rows::Kind, wave::whole},
        };
        let entry = whole(Haul::entry(head, slot));
        Self(entry, marker::PhantomData)
    }

    /// comes back however it ends
    pub(super) const fn told(mut self) -> Self {
        self.0.flags &= !ring::raw::SILENT;
        self
    }
}

pub trait Sealed {}

impl Sealed for queue::Zero {}
impl Sealed for queue::One {}
impl Sealed for queue::Two {}
impl Sealed for queue::Three {}

/// a request in flight; its completion must be taken
#[must_use]
pub struct Flight<K>(marker::PhantomData<(*mut (), K)>);

impl<'q, 'd, C> Slots<'q, 'd, C> {
    pub(super) const fn new(entries: ring::raw::Entries<'q>) -> Self {
        let left = marker::PhantomData;
        Self { entries, left }
    }
}

impl<'q, 'd, C: queue::More> Slots<'q, 'd, C> {
    pub fn end<F: queue::Field>(self, slot: queue::Slot<'d>, note: u32) -> Flight<queue::Shut> {
        use crate::queue::sealed::rows::Kind;
        use libc::SHUT_RDWR;
        let mut ask = Ask::<queue::Shut>::new((), slot);
        ask.0.length = SHUT_RDWR.cast_unsigned();
        let word = rows::word::<F>(queue::Shut::OP, note.into());
        self.push::<_, false>(ask, word).0
    }

    pub fn reset(self, slot: queue::Slot<'d>) -> Slots<'q, 'd, C::Less> {
        use crate::queue::Connect;
        use libc::AF_UNSPEC;
        const ADDRESS: &[u8; 16] = &[AF_UNSPEC as u8; 16];
        self.silent(Ask::<Connect>::new(ADDRESS, slot), LOOSE)
    }

    pub fn close(self, slot: queue::Slot<'d>) -> Slots<'q, 'd, C::Less> {
        use dope_sys::ring::raw::CLOSE;
        let entry = ring::raw::Entry {
            index: slot.place(),
            ..ring::raw::Entry::new(CLOSE, 0)
        };
        self.silent(Ask::<()>(entry, marker::PhantomData), OURS)
    }

    /// ends the request of this word, which comes back by itself; it may just have done so
    pub(super) fn cancel(self, word: u64) -> Slots<'q, 'd, C::Less> {
        use dope_sys::ring::raw::CANCEL;
        let entry = ring::raw::Entry {
            address: word,
            ..ring::raw::Entry::new(CANCEL, -1)
        };
        self.silent(Ask::<()>(entry, marker::PhantomData), LOOSE)
    }

    /// bounds what the kernel holds of a connection
    pub fn set(mut self, slot: queue::Slot<'d>, set: queue::Set) -> Slots<'q, 'd, C::Less> {
        use dope_sys::ring::raw::{COMMAND, TABLE};
        let entry = ring::raw::Entry {
            flags: ring::raw::SILENT | TABLE,
            word: LOOSE,
            ..slot.entry(COMMAND)
        };
        let (option, value) = set.option();
        // SAFETY: `More` keeps this place free
        unsafe { self.entries.option(option, value, entry) };
        self.skip()
    }

    fn silent<K>(self, mut ask: Ask<'d, K>, word: u64) -> Slots<'q, 'd, C::Less> {
        ask.0.flags |= ring::raw::SILENT;
        self.push::<_, false>(ask, word).1
    }

    pub fn ask<K, F: queue::Field>(
        self,
        slot: queue::Slot<'d>,
        note: u32,
    ) -> (Flight<K>, Slots<'q, 'd, C::Less>)
    where
        K: for<'a> rows::Kind<Args<'a> = (), To<'a> = queue::Slot<'a>>,
    {
        let word = rows::word::<F>(K::OP, note.into());
        self.push::<K, false>(Ask::new((), slot), word)
    }

    pub fn skip(self) -> Slots<'q, 'd, C::Less> {
        Slots::new(self.entries)
    }

    pub(super) fn push<K, const LENT: bool>(
        mut self,
        ask: Ask<'d, K>,
        word: u64,
    ) -> (Flight<K>, Slots<'q, 'd, C::Less>) {
        let entry = ring::raw::Entry { word, ..ask.0 };
        // SAFETY: `More` keeps this place free, and `Ask` borrows for 'd, which outlives the ring
        unsafe {
            if LENT {
                self.entries.lend(entry);
            } else {
                self.entries.push(entry);
            }
        }
        (Flight(marker::PhantomData), self.skip())
    }
}

/// a completion, which must be opened
///
/// ```compile_fail,E0308
/// use dope::queue::{Event, Opened, Zero};
///
/// fn land<'q>(event: Event<'q, '_, Zero>) -> Opened<'q> {
///     drop(event)
/// }
/// ```
#[must_use]
pub struct Event<'q, 'd, C> {
    head: ring::raw::Head<'q>,
    ring: marker::PhantomData<(region::Sprout<'d, ()>, C)>,
}

/// valid until the next completion is opened
///
/// ```compile_fail,E0499
/// use dope::native::Engine;
/// use dope::queue::{Batch, Shut, Tag, Zero};
///
/// fn late(batch: &mut Batch<'_, '_, Zero, Engine>) -> Option<u32> {
///     let (old, _) = batch.once::<Tag<1>, Shut>()?;
///     let _ = batch.front();
///     Some(old.read().0)
/// }
/// ```
#[must_use]
pub struct Receipt<'q, 'd, F, K> {
    pub(super) row: rows::Row,
    pub(super) opened: Opened<'q>,
    ring: marker::PhantomData<(region::Sprout<'d, F>, K)>,
}

/// one completion has been read, so the next may be
#[must_use]
pub struct Opened<'q>(marker::PhantomData<&'q mut ()>);

impl<'q, 'd, C> Event<'q, 'd, C> {
    pub(super) const fn new(head: ring::raw::Head<'q>) -> Self {
        let ring = marker::PhantomData;
        Self { head, ring }
    }

    /// checks the field and the kind in one word
    pub fn once<F: queue::Field, K: rows::Kind>(
        self,
    ) -> Result<(Receipt<'q, 'd, F, K>, Slots<'q, 'd, C>), Self> {
        use crate::queue::sealed::rows::belongs;
        if !belongs::<F, K>(self.head.as_ref()) {
            return Err(self);
        }
        let (row, entries) = rows::Row::take(self.head);
        let receipt = Receipt {
            row,
            opened: Opened(marker::PhantomData),
            ring: marker::PhantomData,
        };
        Ok((receipt, Slots::new(entries)))
    }

    #[cold]
    pub fn stray(self) -> Opened<'q> {
        let (row, _) = self.head.take();
        if row.word != LOOSE {
            use crate::queue::sealed::rows::stray;
            stray(&row)
        }
        Opened(marker::PhantomData)
    }
}

impl<'q, F: queue::Field, K: for<'a> rows::Kind<Args<'a> = ()>> Receipt<'q, '_, F, K> {
    pub fn read(self) -> (u32, K::Reply, Opened<'q>) {
        let Self { row, opened, .. } = self;
        (row.note(), K::reply(row), opened)
    }
}

const _: () = {
    assert!(size_of::<Flight<()>>() == 0 && size_of::<Opened<'_>>() == 0);
    assert!(size_of::<Event<'_, '_, queue::Two>>() == 24);
    assert!(size_of::<Receipt<'_, '_, (), ()>>() == 16);
};
