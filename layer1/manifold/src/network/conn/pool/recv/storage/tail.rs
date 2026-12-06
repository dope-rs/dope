use dope_core::dope_sys::io::reactor::event::Report;
use dope_core::driver::retained::flight;
use std::{convert::Infallible, iter, mem::ManuallyDrop, ops::Deref, ptr};

use dope_core::driver::{
    self, life,
    result::SubmitError,
    route::{
        self, Identity,
        indices::SlotIndex,
        table::{self, Slab, borrows, conn, entries::occupied},
    },
    schedule, settings,
};
use o3::{alloc::BoxSliceExt, depot::queue::indexed::fifo, mem};

use crate::network::{
    conn::{
        pool::{
            Key, Keyspace, Lookup,
            recv::{
                self,
                storage::{self, Seal},
            },
        },
        slot::types,
    },
    wire::{
        self,
        open::Runtime as _,
        receive::{Chunk, mode::Disabled},
    },
};

pub struct Table<T, Tag: route::Tag, S, R> {
    pub(crate) slab: Slab<T, Tag>,
    pub(crate) tail: S,
    pub(crate) storage: R,
}

impl<T, Tag: route::Tag, S, R> Table<T, Tag, S, R> {
    pub(crate) fn access(&mut self) -> borrows::Access<'_, T, Tag> {
        self.slab.access()
    }
}

impl<T, Tag: route::Tag, S, R> Deref for Table<T, Tag, S, R> {
    type Target = Slab<T, Tag>;

    fn deref(&self) -> &Self::Target {
        &self.slab
    }
}

impl<T, ID: Identity, S: Store> Table<T, ID, S, conn::Capacity> {
    pub(crate) fn try_new(cap: conn::Capacity) -> Result<Self, dope_net::Resource> {
        Ok(Self {
            slab: Slab::try_new(cap.into()).map_err(dope_net::Resource::Allocation)?,
            tail: S::try_new(cap)?,
            storage: cap,
        })
    }

    pub(crate) fn try_storage<'d, P: storage::raw::Mode, R>(
        self,
        bufs: settings::Buffers,
        driver: driver::Reference<'d>,
    ) -> Result<Stored<'d, T, ID, S, P, R>, dope_net::Resource> {
        let cap = self.storage;
        let storage = P::try_storage::<R>(cap, bufs, driver)?;
        let rearm = fifo::List::try_count(table::Capacity::from(cap))
            .map_err(dope_net::Resource::Allocation)?;
        Ok(Table {
            slab: self.slab,
            tail: self.tail,
            storage: recv::State { storage, rearm },
        })
    }
}

type Selected<'a, 'd, T, ID, S, P, R> = (Slot<'a, T, ID, S>, recv::Borrow<'a, 'd, ID, P, R>);

type Blocked<'a, 'w, 'd, ID, W, S, T, P, C> = (
    Slot<'a, ManuallyDrop<types::Entry<'w, 'd, ID, W, S>>, ID, T>,
    recv::Borrow<'a, 'd, ID, P, C>,
    SubmitError,
);

impl<'d, T, ID: Identity, S, P: storage::raw::Mode, R> Stored<'d, T, ID, S, P, R> {
    pub(crate) fn try_entry<'a>(
        &'a mut self,
        key: Key<'d, ID>,
    ) -> Lookup<Selected<'a, 'd, T, ID, S, P, R>, ID>
    where
        'd: 'a,
        R: 'a,
    {
        use o3::depot::raw::Proof;
        let entry = self.slab.access().try_occupied(key.parts())?;
        // SAFETY: this occupied entry retains the same table's fixed receive domain.
        let recv = unsafe { Proof::new((&mut self.storage, key)) }.into();
        Ok((
            Slot {
                entry,
                tail: &mut self.tail,
            },
            recv,
        ))
    }

    pub(crate) fn pending(&self) -> usize {
        self.storage.rearm.len()
    }
}

impl<'w, 'd: 'w, ID, W, S, T, P: storage::raw::Mode, C>
    Table<ManuallyDrop<types::Entry<'w, 'd, ID, W, S>>, ID, T, recv::State<'d, P, C>>
where
    ID: Identity + 'd,
    W: wire::Spec + 'd,
{
    pub(crate) fn flush_recv<'a>(
        &'a mut self,
        keys: Keyspace<'d, ID>,
        flights: &flight::raw::Slots<'d, ID>,
        runtime: &mut W::Runtime<'w, 'd, ID>,
        turn: schedule::Turn<'_, 'd>,
        driver: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
    ) -> Result<(), Blocked<'a, 'w, 'd, ID, W, S, T, P, C>>
    where
        'w: 'a,
        S: 'a,
        C: 'a,
    {
        use o3::depot::raw::Proof;
        let work = turn.reborrow().maint();
        if runtime.is_ready() {
            let Some(lease) = work.lease() else {
                return Ok(());
            };
            if let Some(guard) = runtime.take_ready() {
                guard.retry();
                let () = lease.into_parts().1;
            }
        }
        let passes = self.pending();
        let Self {
            slab,
            tail,
            storage,
        } = self;
        let slab = ptr::from_mut(slab);
        for _ in 0..passes {
            let Some(lease) = work.lease() else { break };
            let Some((head, ())) = storage.rearm.pop() else {
                break;
            };
            let () = lease.into_parts().1;
            let index = *head.key();
            // SAFETY: this exclusive table loan outlives every entry. Rearm
            // contains only initialized paired slots; each successful entry
            // loan ends before the next iteration, and an error returns once.
            let mut head = head.into();
            let mut entry = Slab::occupied(unsafe { Proof::new((&mut *slab, index)) });
            let key = keys.bind_table(entry.key());
            let retry = match entry.get_mut().control.engine.recv.stop_pending(driver) {
                Some(retry) => retry,
                None => {
                    match entry.get_mut().submit_recv::<true>(
                        key.target(),
                        flights,
                        driver.context(),
                    ) {
                        Ok(retry) => retry,
                        Err(cause) => {
                            drop(head);
                            // SAFETY: this entry still exclusively holds the same
                            // generation and capacity of the paired receive storage.
                            let recv = unsafe { Proof::new((&mut *storage, key)) }.into();
                            return Err((Slot { entry, tail }, recv, cause));
                        }
                    }
                }
            };
            if retry.is_needed() {
                head.schedule::<true>(());
            }
        }
        Ok(())
    }
}

pub trait Store: Seal + Sized {
    type Value<'a>: 'a
    where
        Self: 'a;
    type Borrow<'a>: IntoIterator<Item = mem::raw::Occupied<'a, Self::Value<'a>>>
    where
        Self: 'a;

    fn try_new(cap: conn::Capacity) -> Result<Self, dope_net::Resource>;
    fn is_pending<T, Tag: route::Tag>(slot: &mut Slot<'_, T, Tag, Self>) -> bool;
    fn bind<'a, T, Tag: route::Tag>(
        slot: &'a mut Slot<'_, T, Tag, Self>,
    ) -> (&'a mut T, Self::Borrow<'a>);
}

impl Store for () {
    type Value<'a> = Infallible;
    type Borrow<'a> = iter::Empty<mem::raw::Occupied<'a, Infallible>>;
    fn try_new(_: conn::Capacity) -> Result<Self, dope_net::Resource> {
        Ok(())
    }

    fn is_pending<T, Tag: route::Tag>(_: &mut Slot<'_, T, Tag, Self>) -> bool {
        false
    }

    fn bind<'a, T, Tag: route::Tag>(
        slot: &'a mut Slot<'_, T, Tag, Self>,
    ) -> (&'a mut T, Self::Borrow<'a>) {
        (slot.entry.get_mut(), iter::empty())
    }
}

pub struct Queued<'w, 'd: 'w, W: wire::Spec + 'w> {
    chunks: Box<[mem::raw::Storage<Chunk<'w, 'd, W, Disabled>>]>,
}

impl<'w, 'd: 'w, W: wire::Spec + 'w> Seal for Queued<'w, 'd, W> {}

impl<'w, 'd: 'w, W: wire::Spec + 'w> Store for Queued<'w, 'd, W> {
    type Value<'a>
        = Chunk<'w, 'd, W, Disabled>
    where
        Self: 'a;
    type Borrow<'a>
        = Option<mem::raw::Occupied<'a, Self::Value<'a>>>
    where
        Self: 'a;
    fn try_new(cap: conn::Capacity) -> Result<Self, dope_net::Resource> {
        Ok(Self {
            chunks: Box::try_init(cap.entries().get(), || mem::raw::Storage::new(()))
                .map_err(dope_net::Resource::Allocation)?,
        })
    }

    fn is_pending<T, Tag: route::Tag>(slot: &mut Slot<'_, T, Tag, Self>) -> bool {
        slot.split().1.get().is_some()
    }

    fn bind<'a, T, Tag: route::Tag>(
        slot: &'a mut Slot<'_, T, Tag, Self>,
    ) -> (&'a mut T, Self::Borrow<'a>) {
        let (conn, tail) = slot.split();
        (conn, tail.occupied())
    }
}

pub struct Slot<'a, T, Tag: route::Tag, S> {
    pub(crate) entry: occupied::Entry<'a, T, Tag>,
    pub(crate) tail: &'a mut S,
}

impl<'a, T, Tag: route::Tag, S> Deref for Slot<'a, T, Tag, S> {
    type Target = occupied::Entry<'a, T, Tag>;

    fn deref(&self) -> &Self::Target {
        &self.entry
    }
}

impl<T, Tag: route::Tag, S> Slot<'_, T, Tag, S> {
    pub(crate) fn get_mut(&mut self) -> &mut T {
        self.entry.get_mut()
    }
}

impl<'w, 'd: 'w, T, Tag: route::Tag, W: wire::Spec + 'w> Slot<'_, T, Tag, Queued<'w, 'd, W>> {
    pub(crate) fn split(&mut self) -> (&mut T, &mut mem::raw::Storage<Chunk<'w, 'd, W, Disabled>>) {
        use o3::depot::raw::Proof;
        // SAFETY: this original occupied entry and tail retain their fixed paired allocations.
        let chunk =
            unsafe { Proof::new((self.tail.chunks.as_mut(), self.entry.index() as usize)) }.into();
        (self.entry.get_mut(), chunk)
    }
}

impl<'a, 'd: 'a, T, ID: Identity, S> Slot<'a, T, ID, S> {
    pub(crate) fn at<P: storage::raw::Mode, R: 'a>(
        table: &'a mut Stored<'d, T, ID, S, P, R>,
        keys: Keyspace<'d, ID>,
        index: SlotIndex,
    ) -> Option<Selected<'a, 'd, T, ID, S, P, R>> {
        use o3::depot::raw::Proof;
        let entry = table.slab.access().at(index)?;
        // SAFETY: the admitted resident comes from this same paired table.
        let recv = unsafe { Proof::new((&mut table.storage, keys.bind_table(entry.key()))) }.into();
        Some((
            Self {
                entry,
                tail: &mut table.tail,
            },
            recv,
        ))
    }
}

type Stored<'d, T, ID, S, P, R> = Table<T, ID, S, recv::State<'d, P, R>>;
