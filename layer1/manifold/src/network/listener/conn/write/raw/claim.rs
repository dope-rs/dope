use crate::network::{
    conn::egress::{self, exec, metadata::pool::store::index::Index, reserve},
    listener::{
        self, Queue,
        conn::{
            deadline::Kind,
            write::{self, End, HEADER_CAPACITY},
        },
        writer::memory,
    },
    wire,
};
use dope_core::{
    driver::{self, retained::flight, route::Identity, schedule::app},
    io::transfer,
};
use dope_net::link::egress::{Geometry, Resident, data};
use o3::{
    base::{Either, cell::region},
    buffer::resident::bound,
    mem,
};
use std::{mem::MaybeUninit, pin, ptr};

type Queued<'a, 'd, B, K, M, Slots> = (
    listener::raw::Lease<memory::Header>,
    Slots,
    Queue<'a, 'd, B, K, M>,
    egress::Pending,
);

pub(super) enum Claim<
    'a,
    'd: 'a,
    ID: Identity,
    B: data::raw::Payload<'d>,
    K: Copy,
    M: exec::Mode,
    Q: reserve::Geometry,
    G: bound::Bound,
> where
    Queued<'a, 'd, B, K, M, Q::Slots<'d>>: 'a,
{
    Direct {
        home: memory::DirectSlot<'d, B, K>,
        slots: &'a flight::raw::Slots<'d, ID>,
    },
    Queued(G::Stored<'a, Queued<'a, 'd, B, K, M, Q::Slots<'d>>>),
}

impl<
    'a,
    'd: 'a,
    ID: Identity,
    B: data::raw::Payload<'d>,
    K: Copy,
    M: exec::Mode,
    Q: reserve::Geometry,
    G: bound::Bound,
> Claim<'a, 'd, ID, B, K, M, Q, G>
{
    pub(super) fn header(&mut self) -> &mut [MaybeUninit<u8>; HEADER_CAPACITY] {
        match self {
            Claim::Direct { home, .. } => unsafe {
                pin::Pin::new_unchecked(&mut *home.home.as_ref().get())
                    .project()
                    .header
                    .project()
                    .bytes
            },
            Claim::Queued(queued) => {
                let (header, _, _, _) = G::get_mut(queued);
                unsafe {
                    pin::Pin::new_unchecked(&mut *header.entry.cast::<memory::Header>().as_ptr())
                        .project()
                        .bytes
                }
            }
        }
    }

    /// # Safety
    /// One body is staged in this reservation. End its owned phase after dropping the body.
    pub(super) unsafe fn discard(&mut self, driver: &mut driver::Local<'d>) {
        match self {
            Claim::Direct { home, .. } => {
                let frame = unsafe { &mut *home.home.as_ref().get() };
                unsafe { frame.source.assume_init_drop() };
            }
            Claim::Queued(queued) => {
                let (_, slots, queue, _) = G::get_mut(queued);
                let value = &queue.pool.store.node(Q::last(slots)).cell;
                let cell = driver.region_token().borrow_mut(value);
                unsafe { cell.value.assume_init_drop() };
            }
        }
    }

    /// # Safety
    /// Consume this unpublished reservation once using the writer that admitted it.
    pub(super) unsafe fn abandon<'w, W: wire::Spec + 'w + 'd>(
        &mut self,
        writer: &mut write::raw::Writer<'a, 'w, 'd, ID, W, B, K>,
    ) where
        'd: 'w,
    {
        match self {
            Self::Direct { home, .. } => {
                writer.writes.release(unsafe { ptr::read(home) });
                writer.schedule.cancel(writer.source, Kind::Send);
            }
            Self::Queued(queued) => {
                let (header, slots, queue, pending) = G::into_inner(unsafe { ptr::read(queued) });
                writer.writes.headers.wake(header);
                // SAFETY: these are the unpublished slots and charged credit of this reservation.
                unsafe { Q::rollback(slots, queue, writer.driver.region_token()) };
                writer.cancel_idle(pending);
            }
        }
    }

    /// # Safety
    /// The queue owns this unpublished first slot and its prefix credit.
    unsafe fn prefix(
        token: &mut region::Token<region::Identity<'d>>,
        queue: Queue<'a, 'd, B, K, M>,
        first: Index<'d>,
        header: listener::raw::Lease<memory::Header>,
        len: memory::NonZero,
    ) {
        let cell = token.borrow_mut(&queue.pool.store.node(first).cell);
        cell.value.write((
            Either::Left(listener::raw::Owned { slot: header, len }),
            MaybeUninit::uninit(),
        ));
        // SAFETY: the caller has retained the unpublished prefix slot and its charge.
        unsafe {
            queue.publish(
                token,
                first,
                Geometry::new(len.transfer(), Q::PREFIX),
                Resident::ZERO,
            )
        };
    }

    /// # Safety
    /// Consume this empty-body reservation once with its writer, work lease and initialized length.
    pub(super) unsafe fn finish<'w, W: wire::Spec + 'w + 'd>(
        &mut self,
        writer: &mut write::raw::Writer<'a, 'w, 'd, ID, W, B, K>,
        work: app::Lease<'a, 'd>,
        written: memory::Len,
        end: End,
    ) where
        'd: 'w,
    {
        match self {
            Claim::Direct { home, slots } => {
                let home = unsafe { ptr::read(home) };
                let slots = *slots;
                match written.transfer().nonzero() {
                    Some(total) => writer.begin_direct(home, slots, total, None, work, end),
                    None => {
                        writer.writes.release(home);
                        writer.schedule.cancel(writer.source, Kind::Send);
                        writer.end(end);
                    }
                }
            }
            Claim::Queued(queued) => {
                let (header, slots, queue, pending) = G::into_inner(unsafe { ptr::read(queued) });
                let token = writer.driver.region_token();
                let Some(len) = written.nonempty() else {
                    writer.writes.headers.wake(header);
                    // SAFETY: this empty output still owns this exact unpublished reservation.
                    unsafe { Q::rollback(slots, queue, token) };
                    writer.end(end);
                    writer.cancel_idle(pending);
                    return;
                };
                // SAFETY: the original empty phase owns these slots; no second body remains.
                let first = unsafe { Q::prefix(slots, queue, token) };
                unsafe { Self::prefix(token, queue, first, header, len) };
                writer.commit(work, end);
            }
        }
    }
}

impl<'a, 'd: 'a, ID: Identity, B: data::raw::Payload<'d>, K: Copy, M: exec::Mode, G: bound::Bound>
    Claim<'a, 'd, ID, B, K, M, reserve::Capacity<HEADER_CAPACITY>, G>
{
    pub(super) fn stage<T: mem::raw::Convert<B>>(
        &mut self,
        driver: &mut driver::Local<'d>,
        body: T,
    ) {
        match self {
            Claim::Direct { home, .. } => {
                let frame = unsafe { &mut *home.home.as_ref().get() };
                frame
                    .source
                    .write((mem::raw::Convert::into(body), MaybeUninit::uninit()));
            }
            Claim::Queued(queued) => {
                let (_, slots, queue, _) = G::get_mut(queued);
                let second = slots.1;
                let cell = driver
                    .region_token()
                    .borrow_mut(&queue.pool.store.node(second).cell);
                cell.value.write((
                    Either::Right(mem::raw::Convert::into(body)),
                    MaybeUninit::uninit(),
                ));
            }
        }
    }
}

impl<
    'a,
    'w,
    'd: 'a + 'w,
    ID: Identity,
    W: wire::Spec + 'd,
    B: data::raw::Payload<'d>,
    K: Copy,
    M: exec::Mode,
    G: bound::Bound,
    const MEASURED: bool,
> super::Output<'a, 'w, 'd, ID, W, B, K, M, reserve::Capacity<HEADER_CAPACITY>, G, true, MEASURED>
{
    pub(super) fn publish(
        output: mem::slot::Occupied<'_, Self>,
        written: memory::Len,
        geometry: Geometry,
        total: transfer::NonZero,
        tag: K,
        end: End,
    ) {
        let mut backing = output.into_uninit();
        // SAFETY: this occupied output owns the staged body, reservation and work lease.
        let this = unsafe { backing.get_mut().assume_init_mut() };
        let work = unsafe { ptr::read(&this.work) };
        let writer = &mut this.writer;
        match &mut *this.reservation {
            Claim::Direct { home, slots } => {
                let home = unsafe { ptr::read(home) };
                let slots = *slots;
                let flight = unsafe { &mut *home.home.as_ref().get() };
                unsafe { flight.source.assume_init_mut() }.1.write(tag);
                flight.position.write(B::Position::default());
                writer.begin_direct(home, slots, total, Some(geometry.wire()), work, end);
            }
            Claim::Queued(queued) => {
                let (header, (first, second, bounds), queue, _) =
                    G::into_inner(unsafe { ptr::read(queued) });
                let token = writer.driver.region_token();
                let prefix = <reserve::Capacity<HEADER_CAPACITY> as reserve::Geometry>::PREFIX;
                let rest = Resident::new(bounds.body() - geometry.resident().raw());
                match written.nonempty() {
                    Some(len) => {
                        unsafe {
                            Claim::<ID, B, K, M, reserve::Capacity<HEADER_CAPACITY>, G>::prefix(
                                token, queue, first, header, len,
                            )
                        };
                    }
                    None => {
                        writer.writes.headers.wake(header);
                        queue.rollback_one(token, first, prefix);
                    }
                }
                let cell = token.borrow_mut(&queue.pool.store.node(second).cell);
                unsafe { cell.value.assume_init_mut() }.1.write(tag);
                unsafe { queue.publish(token, second, geometry, rest) };
                writer.commit(work, end);
            }
        }
    }
}
