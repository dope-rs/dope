use crate::{
    queue::{self, sealed::rows},
    socket::option,
    timer,
};
use dope_sys::{kernel, ring, socket};
use o3::proof::{self, region};
use std::{fmt, marker, num, os::fd, ptr};

/// places in the ring's table of files
pub struct Files<'d> {
    first: num::NonZeroU32,
    count: u32,
    ring: marker::PhantomData<region::Sprout<'d, ()>>,
}

/// one place in the table of files
#[derive(Clone, Copy, Eq, PartialEq)]
pub struct Slot<'d>(num::NonZeroU32, marker::PhantomData<region::Sprout<'d, ()>>);

/// the queue between this worker and the kernel
pub struct Ring<'d, K: ring::raw::Kernel = native::Engine> {
    port: dope_sys::ring::raw::Port<K>,
    fields: [u64; 4],
    files: num::NonZeroU32,
    free: num::NonZeroU32,
    last: u64,
    ring: marker::PhantomData<region::Sprout<'d, ()>>,
}

/// completions in the order they landed
pub struct Batch<'q, 'd, C, K: ring::raw::Kernel = native::Engine> {
    port: ring::raw::Batch<'q, K>,
    ring: marker::PhantomData<(C, region::Sprout<'d, ()>)>,
}

/// the kernel has taken every entry: how many returns have come, and how many were read
pub struct Handed<'r, 'd> {
    pub(super) made: u32,
    pub(super) read: u32,
    queue: marker::PhantomData<(&'r mut (), region::Sprout<'d, ()>)>,
}

/// what runs on a ring from its opening to its end
pub trait Start<K: ring::raw::Kernel = native::Engine>: Sized {
    type Store: ?Sized;
    /// never dropped: a type that needs drop does not compile, `MaybeUninit` holds one
    type Bed<'d>: proof::Primal
    where
        Self: 'd;
    type Out;

    fn start<'d>(
        self,
        ring: &mut Ring<'d, K>,
        seed: region::Sprout<'d, ()>,
        store: &'d mut Self::Store,
        bed: &'d mut Self::Bed<'d>,
    ) -> Self::Out
    where
        Self: 'd;
}

struct Frame<'p, P, K, S> {
    plan: &'p P,
    start: S,
    kernel: marker::PhantomData<K>,
}

impl<P: ring::raw::Open<K>, K: ring::raw::Kernel, S: Start<K>> region::Enter<S::Store>
    for Frame<'_, P, K, S>
{
    type Bed<'d>
        = S::Bed<'d>
    where
        Self: 'd,
        S::Store: 'd;
    type Payout = Result<S::Out, ring::Refuse>;

    fn run<'d>(
        self,
        seed: region::Sprout<'d, ()>,
        store: &'d mut S::Store,
        bed: &'d mut S::Bed<'d>,
    ) -> Self::Payout
    where
        Self: 'd,
    {
        let mut ring = Ring {
            port: dope_sys::ring::raw::Port::open(self.plan)?,
            fields: [0; 4],
            files: self.plan.plan().files,
            free: num::NonZeroU32::MIN,
            last: 0,
            ring: marker::PhantomData,
        };
        let out = self.start.start(&mut ring, seed, store, bed);
        ring.port.flush();
        Ok(out)
    }
}

impl<K: ring::raw::Kernel> Ring<'_, K> {
    /// `plan` is a [`ring::Plan`], or a `native::Thread` that also places the thread of a polled ring
    pub fn mount<S: Start<K>>(
        plan: &impl ring::raw::Open<K>,
        store: &mut S::Store,
        start: S,
    ) -> Result<S::Out, ring::Refuse> {
        let kernel = marker::PhantomData;
        region::Sprout::enter(
            store,
            Frame {
                plan,
                start,
                kernel,
            },
        )
    }
}

impl<'d, K: ring::raw::Kernel> Ring<'d, K> {
    pub fn lease<F: queue::Field>(&mut self) -> Option<rows::Lease<'d, F>> {
        const { assert!(F::ID != u8::MAX) }
        let word = &mut self.fields[usize::from(F::ID / 64)];
        let bit = 1 << (F::ID % 64);
        let free = *word & bit == 0;
        *word |= bit;
        free.then_some(rows::Lease(marker::PhantomData))
    }

    pub fn files(&mut self, count: u32) -> Option<Files<'d>> {
        let first = self.free;
        let end = first.checked_add(count)?;
        if end > self.files {
            return None;
        }
        self.free = end;
        Some(Files {
            first,
            count,
            ring: marker::PhantomData,
        })
    }

    pub fn install(
        &mut self,
        slot: Slot<'d>,
        file: fd::BorrowedFd<'_>,
    ) -> Result<(), kernel::Error> {
        self.port.install(slot.0, file)
    }

    pub fn socket(
        &mut self,
        slot: Slot<'d>,
        domain: socket::Domain,
        alive: Option<option::Period>,
    ) -> Result<(), kernel::Error> {
        use crate::socket::option::Set;
        let alive = if domain == socket::Domain::Unix {
            None
        } else {
            alive
        };
        self.port.socket(slot.0, domain, Set::alive(alive).values())
    }

    pub(in crate::queue) fn provide(
        &mut self,
        group: u8,
        count: ring::Depth,
    ) -> Result<ptr::NonNull<ring::raw::Buf>, kernel::Error> {
        self.port.provide(group.into(), count)
    }

    pub fn now(&mut self) -> timer::Tick {
        use dope_sys::System;
        self.last = System::mono().max(self.last + 1);
        timer::Tick::new(self.last)
    }

    pub const fn is_full<C: queue::Count>(&self) -> bool {
        self.port.room() < C::N
    }

    pub fn room<C: queue::Count>(&mut self) -> Result<queue::Slots<'_, 'd, C>, ring::Full> {
        if self.is_full::<C>() {
            return Err(ring::Full);
        }
        Ok(queue::Slots::new(self.port.entries()))
    }

    pub const fn batch<C: queue::Count>(&mut self) -> Batch<'_, 'd, C, K> {
        Batch {
            port: self.port.batch(C::N),
            ring: marker::PhantomData,
        }
    }

    pub const fn is_told(&self) -> bool {
        self.port.is_told()
    }

    pub const fn is_empty(&self) -> bool {
        self.port.is_empty()
    }

    /// waits for a completion until `due` at most; a full polled ring does not wait
    pub fn enter(&mut self, now: timer::Tick, due: timer::Due) {
        use crate::queue::Three;
        use dope_sys::ring::raw::Until;
        let until = if due.is_past(now) || K::AWAY && self.is_full::<Three>() {
            Until::Commit
        } else if due.is_none() {
            Until::Event
        } else {
            use dope_sys::time::Timespec;
            Until::At(Timespec::new(due.ns()))
        };
        self.port.enter(until);
    }
}

impl<'q, 'd, C: queue::Count, K: ring::raw::Kernel> Batch<'q, 'd, C, K> {
    pub const fn most(self, most: u32) -> Self {
        Self {
            port: self.port.most(most),
            ring: marker::PhantomData,
        }
    }

    pub const fn is_over(&self) -> bool {
        self.port.is_over()
    }

    /// stays the front until it is opened
    #[inline(always)]
    pub fn front(&mut self) -> Option<queue::Event<'_, 'd, C>> {
        self.port.front().map(queue::Event::new)
    }

    #[inline(always)]
    pub fn once<F: queue::Field, R: rows::Kind>(
        &mut self,
    ) -> Option<(queue::Receipt<'_, 'd, F, R>, queue::Slots<'_, 'd, C>)> {
        self.front()?.once().ok()
    }

    pub const fn handed(&mut self) -> Option<Handed<'_, 'd>> {
        use dope_sys::ring::raw::Count;
        let Some(Count { made, read }) = self.port.count() else {
            return None;
        };
        Some(Handed {
            made,
            read,
            queue: marker::PhantomData,
        })
    }

    #[cold]
    pub fn hand(&mut self) -> Option<Handed<'_, 'd>> {
        self.port.hand();
        self.handed()
    }
}

impl<'d> Files<'d> {
    pub fn at(&self, row: u32) -> Slot<'d> {
        if row >= self.count {
            use dope_sys::kernel::raw::Native;
            Native::invalid(format_args!("file place {row} of {}", self.count));
        }
        Slot(self.first.saturating_add(row), marker::PhantomData)
    }
}

impl Slot<'_> {
    pub(crate) const fn entry(self, code: u8) -> ring::raw::Entry {
        use dope_sys::ring::raw::TABLE;
        ring::raw::Entry {
            flags: TABLE,
            ..ring::raw::Entry::new(code, self.file())
        }
    }

    pub(in crate::queue) const fn file(self) -> i32 {
        self.0.get().cast_signed()
    }

    /// accept and close count places from one
    pub(in crate::queue) const fn place(self) -> u32 {
        self.0.get() + 1
    }
}

impl fmt::Debug for Slot<'_> {
    fn fmt(&self, out: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(out, "Slot({})", self.0)
    }
}

const _: () = assert!(size_of::<Slot<'_>>() == 4);
