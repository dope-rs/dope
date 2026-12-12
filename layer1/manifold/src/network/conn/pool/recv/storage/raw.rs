use crate::network::conn::Cause;
use crate::network::conn::setup::Native;
use crate::network::wire::receive::mode::Direct;
use dope_core::dope_sys::io::reactor::event::Report;
use dope_core::driver::route::table::entries::{occupied, vacant};
use dope_core::driver::{
    self, life,
    receive::{Absent, Registration, Stale, credit},
    result::{SubmitCause, SubmitError},
    retained::flight,
    route::{
        self, Identity,
        indices::SlotIndex,
        table::{
            self,
            borrows::{self, Grant},
            conn,
        },
    },
    schedule, settings,
};
use dope_net::Resource;
use o3::{buffer::resident, mem};
use o3::{
    depot,
    depot::{
        capacity,
        index::Initialized,
        queue::{indexed::exact, pool},
    },
};
use std::mem::MaybeUninit;
use std::{ops::Deref, ptr, task::Poll};

use crate::network::conn::pool::recv::storage::queue;
use crate::network::conn::pool::{
    Key, Keyspace,
    recv::{self, storage},
};
use crate::network::wire::{
    self,
    open::Runtime as _,
    receive::mode::{Disabled, Enabled, Flag, Parking},
};
use crate::network::{
    self,
    conn::{Rearm, event, slot::types::Control},
};
use dope_core::io::socket;
use storage::tail;

type Admitted<'a, T, K> = depot::raw::Proof<(&'a mut T, K), Initialized<()>>;
type Published<'a, 'd, T, ID, S, P, R> = (
    tail::Slot<'a, T, ID, S>,
    Admitted<'a, recv::State<'d, P, R>, Key<'d, ID>>,
);
type Flushed<'a, 'w, 'd, ID, W, S, T, P, C, N> = Result<
    (),
    (
        storage::Selected<'a, 'd, network::Row<'w, 'd, ID, W, S, N>, ID, T, P, C>,
        SubmitError,
    ),
>;

pub(in crate::network::conn::pool::recv) fn entry<'a, ID: Identity>(
    rearm: &'a mut recv::Rearm<'_, '_, ID>,
) -> exact::Entry<'a, (), SlotIndex> {
    // SAFETY: the projection below binds this queue to the lane of its resident key.
    unsafe { depot::raw::Proof::new((&mut *rearm.queue, rearm.key.lane())) }.into()
}

// SAFETY: the input Live retains the original State and a resident of its paired table.
unsafe impl<'a, 'd, ID: Identity, P: Mode, R: 'a> depot::raw::Project<Key<'d, ID>>
    for &'a mut recv::State<'d, P, R>
{
    type Output = recv::Borrow<'a, 'd, ID, P, R>;

    unsafe fn project(self, key: Key<'d, ID>) -> Self::Output {
        // SAFETY: construction uses the same admitted capacity for both tables.
        let slot = unsafe { depot::raw::Proof::new((&mut self.storage, key.index().into_usize())) };
        recv::Borrow {
            rearm: recv::Rearm {
                queue: &mut self.rearm,
                key,
            },
            storage: P::bind::<R>(slot),
        }
    }
}

/// # Safety
/// Successful construction initializes every logical slot in the supplied capacity.
/// Empty storage projects every admitted logical table slot to its initialized unit.
pub unsafe trait Mode: Flag {
    type Storage<'d, R>;
    type Bound<'a, 'd: 'a, R: 'a>: queue::Ops<'a, 'd, R>;

    fn binding<'a, 'storage: 'a, 'd: 'storage, ID: Identity, R: 'storage>(
        storage: &'a Self::Bound<'storage, 'd, R>,
    ) -> Self::Binding<'a, 'd, ID>;

    fn credits<'a, 'd, R>(_: &'a Self::Storage<'d, R>) -> Option<&'a credit::Storage<'d>> {
        None
    }

    fn credit<'s, 'a, 'd: 'a, R: 'a>(
        _: &'s Self::Bound<'a, 'd, R>,
    ) -> Option<credit::Slot<'s, 'd>> {
        None
    }

    /// Allocates this mode's retained storage for one admitted pool.
    fn try_storage<'d, R>(
        cap: conn::Capacity,
        bufs: settings::Buffers,
        driver: driver::Reference<'d>,
    ) -> Result<Self::Storage<'d, R>, Resource>;

    /// Retains the original admitted slot's exclusive storage borrow.
    fn bind<'a, 'd: 'a, R: 'a>(
        slot: Admitted<'a, Self::Storage<'d, R>, usize>,
    ) -> Self::Bound<'a, 'd, R>;
}

// SAFETY: each admitted logical table slot projects to the initialized unit.
// The complete exclusive storage loan prevents competing mutable projections.
unsafe impl storage::raw::Mode for Disabled {
    type Storage<'d, R> = ();
    type Bound<'a, 'd: 'a, R: 'a> = &'a mut ();

    fn binding<'a, 'storage: 'a, 'd: 'storage, ID: Identity, R: 'storage>(
        _: &'a Self::Bound<'storage, 'd, R>,
    ) -> Self::Binding<'a, 'd, ID> {
        Direct::NEW
    }

    fn try_storage<'d, R>(
        _: conn::Capacity,
        _: settings::Buffers,
        _: driver::Reference<'d>,
    ) -> Result<(), Resource> {
        Ok(())
    }

    fn bind<'a, 'd: 'a, R: 'a>(slot: Admitted<'a, (), usize>) -> Self::Bound<'a, 'd, R> {
        slot.into_inner().0
    }
}

// SAFETY: allocation and binding retain the same fixed event lanes.
unsafe impl storage::raw::Mode for Parking {
    type Storage<'d, R> = storage::Parking<'d, R>;
    type Bound<'a, 'd: 'a, R: 'a> = pool::raw::Lane<'a, event::Completion<'d, R>>;

    fn binding<'a, 'storage: 'a, 'd: 'storage, ID: Identity, R: 'storage>(
        _: &'a Self::Bound<'storage, 'd, R>,
    ) -> Self::Binding<'a, 'd, ID> {
        Direct::NEW
    }

    fn try_storage<'d, R>(
        cap: conn::Capacity,
        bufs: settings::Buffers,
        _: driver::Reference<'d>,
    ) -> Result<storage::Parking<'d, R>, Resource> {
        storage::Parking::try_new(cap, bufs)
    }

    fn bind<'a, 'd: 'a, R: 'a>(
        slot: Admitted<'a, Self::Storage<'d, R>, usize>,
    ) -> Self::Bound<'a, 'd, R> {
        let (storage, index) = slot.into_inner();
        use o3::depot::raw::Proof;
        // SAFETY: the paired table proved this index in the unchanged event extent.
        unsafe { Proof::new((&mut storage.events, index)) }.into()
    }
}

// SAFETY: the admitted event and credit extents share one original connection table.
unsafe impl storage::raw::Mode for Enabled {
    type Storage<'d, R> = storage::Retained<'d, R>;
    type Bound<'a, 'd: 'a, R: 'a> = storage::Loan<'a, 'd, R>;

    fn binding<'a, 'storage: 'a, 'd: 'storage, ID: Identity, R: 'storage>(
        storage: &'a Self::Bound<'storage, 'd, R>,
    ) -> Self::Binding<'a, 'd, ID> {
        storage.get()
    }

    fn credits<'a, 'd, R>(storage: &'a Self::Storage<'d, R>) -> Option<&'a credit::Storage<'d>> {
        Some(&storage.credit)
    }

    fn credit<'s, 'a, 'd: 'a, R: 'a>(
        storage: &'s Self::Bound<'a, 'd, R>,
    ) -> Option<credit::Slot<'s, 'd>> {
        Some(storage.get())
    }

    fn try_storage<'d, R>(
        cap: conn::Capacity,
        bufs: settings::Buffers,
        driver: driver::Reference<'d>,
    ) -> Result<storage::Retained<'d, R>, Resource> {
        let credit = driver
            .scheduler()
            .try_storage(cap)
            .map_err(Resource::Credit)?;
        storage::Retained::try_new(cap, bufs, credit)
    }

    fn bind<'a, 'd: 'a, R: 'a>(
        slot: Admitted<'a, Self::Storage<'d, R>, usize>,
    ) -> Self::Bound<'a, 'd, R> {
        let (storage, index) = slot.into_inner();
        // SAFETY: this mode retains the exact admitted event and credit owners.
        unsafe { bind_retained(storage, index) }
    }
}

/// # Safety
/// The index belongs to the original table paired with this retained storage.
unsafe fn bind_retained<'a, 'd: 'a, R>(
    storage: &'a mut storage::Retained<'d, R>,
    index: usize,
) -> storage::Loan<'a, 'd, R> {
    use o3::depot::raw::Proof;
    // SAFETY: admission supplies the exact lane; the returned loan retains its allocation.
    let events = unsafe { Proof::new((&mut storage.events.events, index)) }.into();
    // SAFETY: retained constructs credit and event storage from the same logical
    // capacity; this original owner and its active generation remain borrowed.
    let credit = unsafe { Proof::new((&storage.credit, index)) }.into();
    storage::Loan::new(events, credit)
}

/// One external slab entry and the two columns of its original connection table.
pub(crate) struct Row<'a, E, S, R> {
    pub(super) entry: E,
    pub(super) tail: &'a mut S,
    pub(super) storage: &'a mut R,
}

impl<E, S, R> Deref for Row<'_, E, S, R> {
    type Target = E;

    fn deref(&self) -> &E {
        &self.entry
    }
}

impl<'a, T, ID: Identity, S, R> Row<'a, Grant<'a, T, ID>, S, R> {
    pub(crate) fn reserve<'d>(
        self,
        keys: Keyspace<'d, ID>,
    ) -> Row<'a, (vacant::Entry<'a, T, ID>, Key<'d, ID>), S, R> {
        let entry = self.entry.reserve();
        let key = keys.bind_table(entry.key());
        Row {
            entry: (entry, key),
            tail: self.tail,
            storage: self.storage,
        }
    }
}

impl<'a, 'd: 'a, T, ID: Identity, S, P: Mode, R: 'a>
    Row<'a, (vacant::Entry<'a, T, ID>, Key<'d, ID>), S, recv::State<'d, P, R>>
{
    pub(crate) fn key(&self) -> Key<'d, ID> {
        self.entry.1
    }

    pub(crate) fn uninit(&mut self) -> &mut MaybeUninit<T> {
        self.entry.0.uninit()
    }

    /// # Safety
    /// All fields in this reservation are initialized and their ownership transfers to the row.
    pub(crate) unsafe fn publish(self) -> Published<'a, 'd, T, ID, S, P, R> {
        let (entry, key) = self.entry;
        let slot = tail::Slot {
            entry: unsafe { depot::raw::Proof::new(entry) }.into(),
            tail: self.tail,
        };
        // SAFETY: reserve bound this exact row's issued key to its paired receive storage.
        (slot, unsafe { depot::raw::Proof::new((self.storage, key)) })
    }
}

impl<'a, 'd: 'a, T, ID: Identity, S, P: Mode, R: 'a>
    Row<'a, borrows::Access<'a, T, ID>, S, recv::State<'d, P, R>>
{
    pub(crate) fn allocated(
        physical: depot::raw::Proof<(Self, SlotIndex), capacity::Physical>,
    ) -> Result<storage::Current<'a, 'd, T, ID, S, P, R>, Self> {
        let (row, slot) = physical.into_inner();
        let Self {
            entry,
            tail,
            storage,
        } = row;
        let physical = unsafe { depot::raw::Proof::new((entry, slot)) };
        match table::Slab::allocated(physical) {
            Ok(entry) => Ok(Row {
                entry,
                tail,
                storage,
            }),
            Err(entry) => Err(Self {
                entry,
                tail,
                storage,
            }),
        }
    }
}

impl<'a, 'd: 'a, T, ID: Identity, S, P: Mode, R: 'a>
    Row<'a, occupied::Entry<'a, T, ID>, S, recv::State<'d, P, R>>
{
    pub(crate) fn get_mut(&mut self) -> &mut T {
        self.entry.get_mut()
    }

    pub(crate) fn select(
        self,
        keys: Keyspace<'d, ID>,
    ) -> storage::Selected<'a, 'd, T, ID, S, P, R> {
        let key = keys.bind_table(self.entry.key());
        self.with_key(key)
    }

    pub(super) fn with_key(self, key: Key<'d, ID>) -> storage::Selected<'a, 'd, T, ID, S, P, R> {
        // SAFETY: only the original table's constructors couple the three columns.
        // Its occupied entry supplies the admitted generation and initialized lane.
        let recv = unsafe { depot::raw::Proof::new((self.storage, key)) }.into();
        (
            tail::Slot {
                entry: self.entry,
                tail: self.tail,
            },
            recv,
        )
    }
}

pub(crate) fn flush<'a, 'w: 'a, 'd: 'w, ID, W, S: 'a, T, P: Mode, C: 'a, N: Native<'d> + 'a>(
    table: &'a mut storage::Stored<'d, network::Row<'w, 'd, ID, W, S, N>, ID, T, P, C>,
    flights: &flight::raw::Slots<'d, ID>,
    runtime: &mut W::Runtime<'w, 'd, ID>,
    turn: schedule::Turn<'_, 'd>,
    driver: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
) -> Flushed<'a, 'w, 'd, ID, W, S, T, P, C, N>
where
    ID: Identity + 'd,
    W: wire::Spec + 'd,
{
    let work = turn.reborrow().maint();
    if runtime.retry_ready(work).is_break() {
        return Ok(());
    }
    let passes = table.pending();
    let tail::Table {
        slab,
        tail,
        storage,
    } = table;
    let slab = ptr::from_mut(slab);
    for _ in 0..passes {
        let Some(lease) = work.lease() else { break };
        let Some((head, ())) = storage.rearm.pop() else {
            break;
        };
        let () = lease.into_parts().1;
        let mut head: exact::Entry<'_, (), SlotIndex> = head.into();
        // SAFETY: rearm contains only occupied rows of this table. Each successful
        // row loan ends before the next iteration; the failed row leaves the loop.
        let mut entry =
            unsafe { depot::raw::Proof::<_, Initialized<()>>::new((&mut *slab, head.index())) }
                .into();
        let control = &mut entry.get_mut().control;
        let retry = match control.engine.recv.stop_pending(driver) {
            Some(retry) => retry,
            None => {
                let key = control.key();
                match arm::<_, _, true>(control, key.target(), flights, driver.context()) {
                    Ok(retry) => retry,
                    Err(cause) => {
                        let row = Row {
                            entry,
                            tail,
                            storage,
                        };
                        return Err((row.with_key(key), cause));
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

pub(crate) fn split<
    'a,
    's,
    'w,
    'd: 'w,
    T,
    Tag: route::Tag,
    W: wire::Spec + 'w,
    P: resident::Payer + 'w,
>(
    slot: &'a mut tail::Slot<'s, T, Tag, tail::Queued<'w, 'd, W, P>>,
) -> (
    &'a mut occupied::Entry<'s, T, Tag>,
    &'a mut mem::raw::Storage<storage::Stash<'w, 'd, W, P>>,
) {
    // SAFETY: the original occupied entry and tail come from the same fixed-capacity table.
    let chunk =
        unsafe { depot::raw::Proof::new((slot.tail.chunks.as_mut(), slot.entry.index() as usize)) }
            .into();
    (&mut slot.entry, chunk)
}

pub(in crate::network::conn::pool::recv) fn arm<
    'w,
    'd: 'w,
    ID: Identity + 'w,
    W: wire::Spec + 'w,
    const RETRY: bool,
>(
    control: &mut Control<'w, 'd, ID, W, impl Native<'d>>,
    target: route::Target<'d, ID>,
    slots: &flight::raw::Slots<'d, ID>,
    ctx: &mut driver::Local<'d>,
) -> Result<Rearm, SubmitError> {
    if RETRY && !control.engine.recv.is_armable(control.is_recv_done()) {
        return Ok(Rearm::Idle);
    }
    if control.engine.recv.is_armed() || (!RETRY && control.is_recv_done()) {
        return Ok(Rearm::Idle);
    }
    let recv = &mut control.engine.recv;
    if !RETRY && recv.is_paused() {
        recv.defer();
        return Ok(Rearm::Idle);
    }
    let Some(fd) = control.engine.establish.fd() else {
        return Ok(Rearm::Idle);
    };
    let probe = match recv.arm.resume() {
        Some(resume) => {
            match Registration::try_acquire(socket::raw::Endpoint::receiver(fd))
                .map(Registration::resume)
            {
                Ok(Ok(Poll::Ready(probe))) => {
                    resume.commit();
                    Some(probe)
                }
                Ok(Ok(Poll::Pending)) => {
                    resume.wait();
                    return Ok(Rearm::Idle);
                }
                Ok(Err(Stale)) | Err(Absent) => {
                    resume.cancel();
                    None
                }
            }
        }
        None => None,
    };
    // SAFETY: the connection row retains this socket until the receive retires.
    let op = match unsafe { socket::raw::Endpoint::submit_recv(fd, ctx, slots, target) } {
        Ok(op) => op,
        Err(error) => match error.cause() {
            SubmitCause::Full => {
                control.engine.recv.defer();
                return Ok(Rearm::Needed);
            }
            SubmitCause::IdentityExhausted => {
                control.discard(Cause::Capacity);
                return Err(error);
            }
        },
    };
    control.engine.recv.armed(op);
    if let Some(probe) = probe {
        probe.commit();
    }
    Ok(Rearm::Idle)
}
