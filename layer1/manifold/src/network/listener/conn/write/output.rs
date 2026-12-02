use super::body::claim_direct;
use crate::network::connection::egress::reserve::geometry::raw::Geometry as _;
use crate::network::{
    connection::{
        egress::{self, exec, reserve},
        pool::{self, pending},
        slot::{transmit, types},
    },
    listener::{
        self,
        conn::{
            Ctx, Queue,
            write::{self, HEADER_CAPACITY, direct},
        },
        writer::{self, deadline, memory},
    },
    wire,
};
use dope_core::{
    driver::{self, retained::flight, route::Identity, schedule::app},
    io::transfer,
};
use dope_net::link::egress::data;
use dope_net::link::egress::data::raw::Payload as _;
use o3::base::Either;
use o3::{
    base::num::bounded,
    buffer::{self, resident::bound},
    mem::slot,
};
use std::{mem::MaybeUninit, pin, task};

#[repr(C)]
pub struct Output<
    'a,
    'w,
    'd: 'a + 'w,
    ID: Identity,
    W: wire::Spec + 'w + 'd,
    B: data::raw::Payload<'d>,
    K: Copy,
    M: exec::Mode,
    Q: reserve::Geometry,
    G: bound::Bound,
    S: Phase<Q, OWNED> = MaybeUninit<dope_net::link::egress::Charge>,
    const OWNED: bool = false,
> {
    source: &'a mut types::Control<'w, 'd, ID, W>,
    send: &'a mut writer::state::Send<'d, B, K>,
    schedule: &'a mut deadline::Schedule<'d, ID>,
    writes: &'a mut memory::Arena<'d, ID, B, K>,
    pending: pending::Handle<'a, 'd, ID>,
    driver: &'a mut driver::Local<'d>,
    work: app::Lease<'a, 'd>,
    reservation: Reservation<'a, 'd, ID, B, K, M, Q, G>,
    written: usize,
    phase: S,
}

enum Reservation<
    'a,
    'd: 'a,
    ID: Identity,
    B: data::raw::Payload<'d>,
    K: Copy,
    M: exec::Mode,
    Q: reserve::Geometry,
    G: bound::Bound,
> where
    (
        memory::HeaderSlot,
        Q::Slots<'d>,
        Queue<'a, 'd, B, K, M>,
        egress::Pending,
    ): 'a,
{
    Direct {
        home: memory::raw::DirectSlot<'d, B, K>,
        slots: &'a flight::Slots<'d, ID>,
    },
    Queued(
        G::Stored<
            'a,
            (
                memory::HeaderSlot,
                Q::Slots<'d>,
                Queue<'a, 'd, B, K, M>,
                egress::Pending,
            ),
        >,
    ),
}

// Existing private output module; these constraints are not re-exported.
// OWNED describes actual payload destruction authority, never stored as a flag.
pub trait Phase<Q: reserve::Geometry, const OWNED: bool>: Sized {
    unsafe fn discard<
        'a,
        'w,
        'd: 'a + 'w,
        ID: Identity,
        W: wire::Spec + 'w + 'd,
        B: data::raw::Payload<'d>,
        K: Copy,
        M: exec::Mode,
        G: bound::Bound,
    >(
        _: &mut Output<'a, 'w, 'd, ID, W, B, K, M, Q, G, Self, OWNED>,
    ) {
    }
}
pub trait Empty<Q: reserve::Geometry>: Phase<Q, false> {}
mod sealed {
    pub trait Measurement {}
    impl Measurement for super::MaybeUninit<dope_net::link::egress::Charge> {}
    impl Measurement for dope_net::link::egress::Charge {}
}
// Re-exported with Output solely as the bound for the two real fact phases.
// It has no operation/callback method and cannot be implemented downstream.
pub trait Measurement: Copy + sealed::Measurement {
    const READY: bool;
}
impl Measurement for MaybeUninit<dope_net::link::egress::Charge> {
    const READY: bool = false;
}
impl Measurement for dope_net::link::egress::Charge {
    const READY: bool = true;
}

impl<const N: usize> Phase<reserve::Prefix<N>, false> for () {}
impl<const N: usize> Empty<reserve::Prefix<N>> for () {}
impl<const N: usize> Phase<reserve::Capacity<N>, false>
    for MaybeUninit<dope_net::link::egress::Charge>
{
}
impl<const N: usize> Empty<reserve::Capacity<N>> for MaybeUninit<dope_net::link::egress::Charge> {}

impl<const N: usize, S: Measurement> Phase<reserve::Capacity<N>, true> for S {
    unsafe fn discard<
        'a,
        'w,
        'd: 'a + 'w,
        ID: Identity,
        W: wire::Spec + 'w + 'd,
        B: data::raw::Payload<'d>,
        K: Copy,
        M: exec::Mode,
        G: bound::Bound,
    >(
        output: &mut Output<'a, 'w, 'd, ID, W, B, K, M, reserve::Capacity<N>, G, Self, true>,
    ) {
        match &mut output.reservation {
            Reservation::Direct { home, .. } => {
                let frame = unsafe { &mut *home.home.as_ref().get() };
                unsafe { frame.source.assume_init_drop() };
            }
            Reservation::Queued(queued) => {
                let (_, slots, queue, _) = G::get_mut(queued);
                let second = slots.1;
                let cell = output
                    .driver
                    .region_token()
                    .borrow_mut(&queue.pool.store.node(second).cell);
                unsafe { cell.value.assume_init_drop() };
            }
        }
    }
}

impl<
    'a,
    'w,
    'd: 'a + 'w,
    ID: Identity,
    W: wire::Spec + 'w + 'd,
    B: data::raw::Payload<'d>,
    K: Copy,
    M: exec::Mode,
    Q: reserve::Geometry,
    G: bound::Bound,
    S: Phase<Q, OWNED>,
    const OWNED: bool,
> Drop for Output<'a, 'w, 'd, ID, W, B, K, M, Q, G, S, OWNED>
{
    fn drop(&mut self) {
        unsafe { S::discard(self) };
        self.abandon();
    }
}

impl<
    'a,
    'w,
    'd: 'a + 'w,
    ID: Identity,
    W: wire::Spec + 'w + 'd,
    B: data::raw::Payload<'d>,
    K: Copy,
    M: exec::Mode,
    Q: reserve::Geometry,
    G: bound::Bound,
    S: Empty<Q>,
> Output<'a, 'w, 'd, ID, W, B, K, M, Q, G, S, false>
{
    pub(super) fn prepare<'out, 'ctx>(
        context: &'a mut Ctx<'ctx, 'w, 'd, ID, W, B, K, M>,
        driver: &'a mut driver::Local<'d>,
        output: &'out mut MaybeUninit<Self>,
        phase: S,
    ) -> Result<slot::Occupied<'out, Self>, write::error::Admission>
    where
        for<'mode> Q: TryFrom<&'mode writer::Reserve<M>>,
        S: Empty<Q>,
    {
        use write::error::Admission;
        use writer::memory::Claim;

        let Some(work) = context.work.lease() else {
            context.source.io().wake_target().wake();
            return Err(Admission::Deferred(write::Deferred::Turn));
        };
        let Ctx {
            source,
            state,
            schedule,
            writes,
            slots,
            pending,
            queue,
            ..
        } = context;
        let source = &mut **source;
        let state = &mut **state;
        let writes = &mut **writes;
        let slots = *slots;
        let pending = *pending;
        let queue = *queue;
        let Some(schedule) = schedule.as_deref_mut() else {
            return Err(Admission::Closed);
        };
        if source.send_status().is_closed() {
            return Err(Admission::Closed);
        }
        let target = source.io().wake_target();
        let physical = pool::raw::Physical::bind(source.key());
        let queued = queue.pending();
        let direct = claim_direct::<ID, W, B, K, M>(
            source,
            &state.send,
            writes,
            queue,
            queued,
            physical,
            target,
            driver.region_token(),
        );
        let reservation = match direct {
            Ok(home) => Reservation::Direct { home, slots },
            Err(direct) => {
                let header = writes.headers.member(physical);
                let prepared = match G::LIMIT {
                    bound::Limit::AtMost(_, proof) => Q::try_from(&queue.pool.mode)
                        .ok()
                        .map(|bounds| (proof, bounds)),
                    bound::Limit::Unbounded => None,
                };
                let Some((header, (proof, bounds))) = header.zip(prepared) else {
                    let cause = match direct {
                        direct::Deferred::Absent => {
                            writes.cancel_header(physical, target);
                            None
                        }
                        direct::Deferred::Busy => writes
                            .cancel_wait(physical, target)
                            .then_some(write::Deferred::OrderedDrain),
                        direct::Deferred::Capacity => Some(write::Deferred::Capacity),
                    };
                    queue.cancel_wait(driver.region_token());
                    let Some(cause) = cause else {
                        return Err(Admission::Rejected(write::Reject::Header));
                    };
                    schedule.ensure_send(source, driver.driver_ref().clock().now());
                    return Err(Admission::Deferred(cause));
                };
                writes.cancel_direct(physical, target);
                let header = match unsafe { writes.headers.claim(header, target) } {
                    Claim::Acquired(header) => header,
                    Claim::Waiting => {
                        queue.cancel_wait(driver.region_token());
                        schedule.ensure_send(source, driver.driver_ref().clock().now());
                        return Err(Admission::Deferred(write::Deferred::Capacity));
                    }
                };
                if Q::CHECK_LANE && !queue.fits(reserve::geometry::queued(bounds).amount()) {
                    writes.headers.wake(header);
                    queue.cancel_wait(driver.region_token());
                    let sending = source.send_status();
                    if matches!(
                        writer::flow::unheld(&sending, &state.send, queued).observe(&sending),
                        writer::flow::Flow::Clear,
                    ) {
                        schedule.cancel_send(source);
                    }
                    return Err(Admission::Rejected(write::Reject::Geometry(
                        reserve::error::Full::Lane(dope_net::link::egress::Credit::new(
                            Q::ENTRIES.into_credit(),
                            bounds.resident(),
                        )),
                    )));
                }
                let now = driver.driver_ref().clock().now();
                let reserved = match queue.poll_reserve(driver.region_token(), bounds, target) {
                    task::Poll::Ready(Ok(slots)) => slots,
                    task::Poll::Ready(Err(cause)) => {
                        writes.headers.wake(header);
                        let sending = source.send_status();
                        if matches!(
                            writer::flow::unheld(&sending, &state.send, queued).observe(&sending),
                            writer::flow::Flow::Clear,
                        ) {
                            schedule.cancel_send(source);
                        }
                        return Err(Admission::Rejected(write::Reject::Geometry(
                            reserve::error::Full::Admission(cause),
                        )));
                    }
                    task::Poll::Pending => {
                        writes.headers.wake(header);
                        schedule.ensure_send(source, now);
                        return Err(Admission::Deferred(write::Deferred::Capacity));
                    }
                };
                Reservation::Queued(G::store(proof, (header, reserved, queue, queued)))
            }
        };
        Ok(slot::raw::Vacant::new(output).insert(Self {
            source,
            send: &mut state.send,
            schedule,
            writes,
            pending,
            driver,
            work,
            reservation,
            written: 0,
            phase,
        }))
    }
}

impl<
    'a,
    'w,
    'd: 'a + 'w,
    ID: Identity,
    W: wire::Spec + 'w + 'd,
    B: data::raw::Payload<'d>,
    K: Copy,
    M: exec::Mode,
    Q: reserve::Geometry,
    G: bound::Bound,
    S: Phase<Q, OWNED>,
    const OWNED: bool,
> Output<'a, 'w, 'd, ID, W, B, K, M, Q, G, S, OWNED>
{
    pub fn close_after(output: slot::Occupied<'_, Self>) {
        let mut backing = output.into_uninit();
        let this = unsafe { backing.get_mut().assume_init_mut() };
        unsafe { S::discard(this) };
        this.abandon();
        let work = unsafe { std::ptr::read(&this.work) };
        drop(work);
        this.source.close_after();
    }

    fn abandon(&mut self) {
        let reservation = unsafe { std::ptr::read(&self.reservation) };
        match reservation {
            Reservation::Direct { home, .. } => {
                self.writes.release_direct(home);
                self.schedule.cancel_send(self.source);
            }
            Reservation::Queued(queued) => {
                let (header, slots, queue, pending) = G::into_inner(queued);
                self.writes.headers.wake(header);
                // SAFETY: these are this output's unpublished slots and charged credit.
                // The same exclusive output loan keeps rejected payloads valid until Drop.
                unsafe { Q::rollback(slots, queue, self.driver.region_token()) };
                if matches!(
                    writer::flow::unheld(&self.source.send_status(), self.send, pending)
                        .observe(&self.source.send_status()),
                    writer::flow::Flow::Clear
                ) {
                    self.schedule.cancel_send(self.source);
                }
            }
        }
    }

    fn begin_direct(
        &mut self,
        home: memory::raw::DirectSlot<'d, B, K>,
        slots: &flight::Slots<'d, ID>,
        total: transfer::NonZero,
        body: Option<transfer::NonZero>,
        work: app::Lease<'a, 'd>,
        end: write::End,
    ) {
        self.send.begin(memory::access::Direct {
            home,
            body,
            progress: memory::access::Progress::new(total),
        });
        self.schedule
            .ensure_send(self.source, self.driver.driver_ref().clock().now());
        let progress =
            memory::access::advance_send(self.source, self.send, slots, self.pending, self.driver);
        let _permit = work.commit();
        apply_end(self.source, end);
        if !matches!(progress, transmit::outcome::Progress::Submitted) {
            self.pending.wake();
        }
    }
}

impl<
    'a,
    'w,
    'd: 'a + 'w,
    ID: Identity,
    W: wire::Spec + 'w + 'd,
    B: data::raw::Payload<'d>,
    K: Copy,
    M: exec::Mode,
    Q: reserve::Geometry,
    G: bound::Bound,
    S: Phase<Q, OWNED>,
    const OWNED: bool,
> Output<'a, 'w, 'd, ID, W, B, K, M, Q, G, S, OWNED>
{
    pub fn len(&self) -> usize {
        self.written
    }

    pub fn is_empty(&self) -> bool {
        self.written == 0
    }

    pub fn remaining(&self) -> usize {
        HEADER_CAPACITY - self.written
    }

    pub fn truncate(&mut self, len: usize) {
        self.written = self.written.min(len);
    }

    pub fn header(&mut self) -> buffer::write::raw::Slice<'_, &mut usize> {
        let bytes = match &mut self.reservation {
            Reservation::Direct { home, .. } => unsafe {
                pin::Pin::new_unchecked(&mut *home.home.as_ref().get())
                    .project()
                    .header
                    .project()
                    .bytes
            },
            Reservation::Queued(queued) => {
                let (header, _, _, _) = G::get_mut(queued);
                unsafe {
                    pin::Pin::new_unchecked(
                        &mut *header.entry.cast::<memory::Header>().as_ptr(),
                    )
                    .project()
                    .bytes
                }
            }
        };
        unsafe { buffer::write::raw::Slice::from_parts(bytes, &mut self.written) }
    }
}

impl<
    'a,
    'w,
    'd: 'a + 'w,
    ID: Identity,
    W: wire::Spec + 'w + 'd,
    B: data::raw::Payload<'d>,
    K: Copy,
    M: exec::Mode,
    G: bound::Bound,
>
    Output<
        'a,
        'w,
        'd,
        ID,
        W,
        B,
        K,
        M,
        reserve::Capacity<HEADER_CAPACITY>,
        G,
        MaybeUninit<dope_net::link::egress::Charge>,
        false,
    >
{
    pub fn stage<'out, T: o3::mem::raw::Convert<B>>(
        output: slot::Occupied<'out, Self>,
        body: T,
    ) -> slot::Occupied<
        'out,
        Output<
            'a,
            'w,
            'd,
            ID,
            W,
            B,
            K,
            M,
            reserve::Capacity<HEADER_CAPACITY>,
            G,
            MaybeUninit<dope_net::link::egress::Charge>,
            true,
        >,
    > {
        let mut backing = output.into_uninit();
        let pointer = backing.get_mut().as_mut_ptr();
        let this = unsafe { &mut *pointer };
        match &mut this.reservation {
            Reservation::Direct { home, .. } => {
                let frame = unsafe { &mut *home.home.as_ref().get() };
                frame
                    .source
                    .write((o3::mem::raw::Convert::into(body), MaybeUninit::uninit()));
            }
            Reservation::Queued(queued) => {
                let (_, slots, queue, _) = G::get_mut(queued);
                let second = slots.1;
                let cell = this
                    .driver
                    .region_token()
                    .borrow_mut(&queue.pool.store.node(second).cell);
                cell.value.write((
                    Either::Right(o3::mem::raw::Convert::into(body)),
                    MaybeUninit::uninit(),
                ));
            }
        }
        // No len/charge/resident traversal occurs here.
        // OWNED affects only the private phase bound and Drop implementation.
        let pointer = pointer.cast::<Output<
            'a,
            'w,
            'd,
            ID,
            W,
            B,
            K,
            M,
            reserve::Capacity<HEADER_CAPACITY>,
            G,
            MaybeUninit<dope_net::link::egress::Charge>,
            true,
        >>();
        std::mem::forget(backing);
        unsafe {
            slot::raw::Vacant::new(&mut *pointer.cast::<MaybeUninit<
                Output<
                    'a,
                    'w,
                    'd,
                    ID,
                    W,
                    B,
                    K,
                    M,
                    reserve::Capacity<HEADER_CAPACITY>,
                    G,
                    MaybeUninit<dope_net::link::egress::Charge>,
                    true,
                >,
            >>())
            .assume_init()
        }
    }
}

impl<
    'a,
    'w,
    'd: 'a + 'w,
    ID: Identity,
    W: wire::Spec + 'w + 'd,
    B: data::raw::Payload<'d>,
    K: Copy,
    M: exec::Mode,
    G: bound::Bound,
    S: Measurement,
> Output<'a, 'w, 'd, ID, W, B, K, M, reserve::Capacity<HEADER_CAPACITY>, G, S, true>
{
    pub fn clear<'out>(
        output: slot::Occupied<'out, Self>,
    ) -> slot::Occupied<
        'out,
        Output<
            'a,
            'w,
            'd,
            ID,
            W,
            B,
            K,
            M,
            reserve::Capacity<HEADER_CAPACITY>,
            G,
            MaybeUninit<dope_net::link::egress::Charge>,
            false,
        >,
    > {
        let mut backing = output.into_uninit();
        let pointer = backing.get_mut().as_mut_ptr();
        let this = unsafe { &mut *pointer };
        unsafe { <S as Phase<reserve::Capacity<HEADER_CAPACITY>, true>>::discard(this) };
        // Charge and MaybeUninit<Charge> are the only Measurement implementations.
        // Both occupy the same last field; the body has just been destroyed.
        let pointer = pointer.cast::<Output<
            'a,
            'w,
            'd,
            ID,
            W,
            B,
            K,
            M,
            reserve::Capacity<HEADER_CAPACITY>,
            G,
            MaybeUninit<dope_net::link::egress::Charge>,
            false,
        >>();
        std::mem::forget(backing);
        unsafe {
            slot::raw::Vacant::new(&mut *pointer.cast::<MaybeUninit<
                Output<
                    'a,
                    'w,
                    'd,
                    ID,
                    W,
                    B,
                    K,
                    M,
                    reserve::Capacity<HEADER_CAPACITY>,
                    G,
                    MaybeUninit<dope_net::link::egress::Charge>,
                    false,
                >,
            >>())
            .assume_init()
        }
    }
}

impl<
    'a,
    'w,
    'd: 'a + 'w,
    ID: Identity,
    W: wire::Spec + 'w + 'd,
    B: data::raw::Payload<'d>,
    K: Copy,
    M: exec::Mode,
    G: bound::Bound,
>
    Output<
        'a,
        'w,
        'd,
        ID,
        W,
        B,
        K,
        M,
        reserve::Capacity<HEADER_CAPACITY>,
        G,
        MaybeUninit<dope_net::link::egress::Charge>,
        true,
    >
{
    pub fn measure_observed<'out>(
        mut output: slot::Occupied<'out, Self>,
    ) -> (
        slot::Occupied<
            'out,
            Output<
                'a,
                'w,
                'd,
                ID,
                W,
                B,
                K,
                M,
                reserve::Capacity<HEADER_CAPACITY>,
                G,
                dope_net::link::egress::Charge,
                true,
            >,
        >,
        o3::buffer::hold::Charge,
    ) {
        let this = output.get_mut();
        let (wire, observed) = match &mut this.reservation {
            Reservation::Direct { home, .. } => {
                let frame = unsafe { &*home.home.as_ref().get() };
                let body = &unsafe { frame.source.assume_init_ref() }.0;
                (body.len(), body.charge())
            }
            Reservation::Queued(queued) => {
                let (_, slots, queue, _) = G::get_mut(queued);
                let second = slots.1;
                let cell = this
                    .driver
                    .region_token()
                    .borrow_mut(&queue.pool.store.node(second).cell);
                let body = &unsafe { cell.value.assume_init_ref() }.0;
                (body.len(), body.charge())
            }
        };
        let charge = dope_net::link::egress::Charge::new(
            dope_net::link::egress::WireBytes::new(wire),
            dope_net::link::egress::ResidentSize::new(observed.resident_bytes),
        );
        (Self::measured(output, charge), observed)
    }

    fn measured<'out>(
        output: slot::Occupied<'out, Self>,
        charge: dope_net::link::egress::Charge,
    ) -> slot::Occupied<
        'out,
        Output<
            'a,
            'w,
            'd,
            ID,
            W,
            B,
            K,
            M,
            reserve::Capacity<HEADER_CAPACITY>,
            G,
            dope_net::link::egress::Charge,
            true,
        >,
    > {
        let mut backing = output.into_uninit();
        let pointer = backing.get_mut().as_mut_ptr();
        unsafe { &mut *pointer }.phase.write(charge);
        // The repr(C) prefix does not depend on the last phase field.
        // Charge and MaybeUninit<Charge> have identical size/alignment.
        let pointer = pointer.cast::<Output<
            'a,
            'w,
            'd,
            ID,
            W,
            B,
            K,
            M,
            reserve::Capacity<HEADER_CAPACITY>,
            G,
            dope_net::link::egress::Charge,
            true,
        >>();
        std::mem::forget(backing);
        unsafe {
            slot::raw::Vacant::new(&mut *pointer.cast::<MaybeUninit<
                Output<
                    'a,
                    'w,
                    'd,
                    ID,
                    W,
                    B,
                    K,
                    M,
                    reserve::Capacity<HEADER_CAPACITY>,
                    G,
                    dope_net::link::egress::Charge,
                    true,
                >,
            >>())
            .assume_init()
        }
    }
}

impl<
    'a,
    'w,
    'd: 'a + 'w,
    ID: Identity,
    W: wire::Spec + 'w + 'd,
    B: data::raw::Payload<'d>,
    K: Copy,
    M: exec::Mode,
    G: bound::Bound,
>
    Output<
        'a,
        'w,
        'd,
        ID,
        W,
        B,
        K,
        M,
        reserve::Capacity<HEADER_CAPACITY>,
        G,
        dope_net::link::egress::Charge,
        true,
    >
{
    pub fn charge(&self) -> dope_net::link::egress::Charge {
        self.phase
    }
}

impl<
    'a,
    'w,
    'd: 'a + 'w,
    ID: Identity,
    W: wire::Spec + 'w + 'd,
    B: data::raw::Payload<'d>,
    K: Copy,
    M: exec::Mode,
    G: bound::Bound,
    S: Measurement,
> Output<'a, 'w, 'd, ID, W, B, K, M, reserve::Capacity<HEADER_CAPACITY>, G, S, true>
{
    fn reject(output: slot::Occupied<'_, Self>) {
        let mut backing = output.into_uninit();
        let this = unsafe { backing.get_mut().assume_init_mut() };
        let work = unsafe { std::ptr::read(&this.work) };
        // The same Root and Token0 loan excludes reuse after free/credit publication.
        // Native reservation and Work return precede the rejected payload destructor.
        this.abandon();
        drop(work);
        unsafe {
            <S as Phase<reserve::Capacity<HEADER_CAPACITY>, true>>::discard(this);
        }
    }
}

impl<
    'a,
    'w,
    'd: 'a + 'w,
    ID: Identity,
    W: wire::Spec + 'w + 'd,
    B: data::raw::Payload<'d>,
    K: Copy,
    M: exec::Mode,
    G: bound::Bound,
    S: Measurement,
> Output<'a, 'w, 'd, ID, W, B, K, M, reserve::Capacity<HEADER_CAPACITY>, G, S, true>
{
    pub fn try_publish(
        mut output: slot::Occupied<'_, Self>,
        tag: K,
        end: write::End,
    ) -> Result<(), write::body::Failure> {
        use write::{body::Failure, error::Cause};

        let charge = if S::READY {
            // The sealed ready phase is exactly Charge; the other phase is
            // MaybeUninit<Charge>, whose read is excluded by this type constant.
            unsafe {
                std::ptr::read(
                    std::ptr::addr_of!(output.phase).cast::<dope_net::link::egress::Charge>(),
                )
            }
        } else {
            let this = output.get_mut();
            match &mut this.reservation {
                Reservation::Direct { home, .. } => {
                    let frame = unsafe { &*home.home.as_ref().get() };
                    dope_net::link::egress::Charge::of(&unsafe { frame.source.assume_init_ref() }.0)
                }
                Reservation::Queued(queued) => {
                    let (_, slots, queue, _) = G::get_mut(queued);
                    let second = slots.1;
                    let cell = this
                        .driver
                        .region_token()
                        .borrow_mut(&queue.pool.store.node(second).cell);
                    dope_net::link::egress::Charge::of(&unsafe { cell.value.assume_init_ref() }.0)
                }
            }
        };
        if let bound::Limit::AtMost(maximum, _) = G::LIMIT
            && charge.resident().get() > maximum
        {
            Self::reject(output);
            return Err(Failure::Bound { charge, maximum });
        }
        let geometry = match charge.try_geometry() {
            Ok(geometry) => geometry,
            Err(dope_net::link::egress::load::Error::Empty(_)) => {
                <Output<
                    'a,
                    'w,
                    'd,
                    ID,
                    W,
                    B,
                    K,
                    M,
                    reserve::Capacity<HEADER_CAPACITY>,
                    G,
                    MaybeUninit<dope_net::link::egress::Charge>,
                    false,
                >>::finish(Self::clear(output), end);
                return Ok(());
            }
            Err(cause) => {
                Self::reject(output);
                return Err(Failure::Mismatch(Cause::Payload(cause)));
            }
        };
        let written = length(output.written);
        let total = match geometry.wire().checked_add(written.transfer()) {
            Ok(total) => total,
            Err(cause) => {
                Self::reject(output);
                return Err(Failure::Mismatch(Cause::Wire(
                    dope_net::link::egress::WireError::Total(cause),
                )));
            }
        };
        Self::publish(output, written, geometry, total, tag, end);
        Ok(())
    }

    fn publish(
        output: slot::Occupied<'_, Self>,
        written: memory::Len,
        geometry: dope_net::link::egress::Geometry,
        total: transfer::NonZero,
        tag: K,
        end: write::End,
    ) {
        let mut backing = output.into_uninit();
        let this = unsafe { backing.get_mut().assume_init_mut() };
        let work = unsafe { std::ptr::read(&this.work) };
        match &mut this.reservation {
            Reservation::Direct { home, slots } => {
                let home = unsafe { std::ptr::read(home) };
                let slots = *slots;
                let flight = unsafe { &mut *home.home.as_ref().get() };
                unsafe { flight.source.assume_init_mut() }.1.write(tag);
                flight.position.write(B::Position::default());
                this.begin_direct(home, slots, total, Some(geometry.wire()), work, end);
            }
            Reservation::Queued(queued) => {
                let (header, (first, second, bounds), queue, _) =
                    G::into_inner(unsafe { std::ptr::read(queued) });
                let token = this.driver.region_token();
                let prefix = reserve::Capacity::<HEADER_CAPACITY>::PREFIX;
                let rest = dope_net::link::egress::Resident::new(
                    bounds.body() - geometry.resident().raw(),
                );
                match written.nonempty() {
                    Some(len) => {
                        let cell = token.borrow_mut(&queue.pool.store.node(first).cell);
                        cell.value.write((
                            Either::Left(listener::raw::Owned { slot: header, len }),
                            MaybeUninit::uninit(),
                        ));
                        unsafe {
                            queue.publish_initialized(
                                token,
                                first,
                                dope_net::link::egress::Geometry::new(len.transfer(), prefix),
                                dope_net::link::egress::Resident::ZERO,
                            );
                        }
                    }
                    None => {
                        this.writes.headers.wake(header);
                        queue.rollback_one(token, first, prefix);
                    }
                }
                let cell = token.borrow_mut(&queue.pool.store.node(second).cell);
                unsafe { cell.value.assume_init_mut() }.1.write(tag);
                unsafe { queue.publish_initialized(token, second, geometry, rest) };
                let _permit = work.commit();
                apply_end(this.source, end);
                this.pending.wake();
            }
        }
    }
}

impl<
    'a,
    'w,
    'd: 'a + 'w,
    ID: Identity,
    W: wire::Spec + 'w + 'd,
    B: data::raw::Payload<'d>,
    K: Copy,
    M: exec::Mode,
    Q: reserve::Geometry,
    G: bound::Bound,
    S: Empty<Q>,
> Output<'a, 'w, 'd, ID, W, B, K, M, Q, G, S, false>
{
    pub fn finish_and_wake(output: slot::Occupied<'_, Self>, end: write::End) {
        let target = output.source.io().wake_target();
        Self::finish(output, end);
        target.wake();
    }

    pub fn finish(output: slot::Occupied<'_, Self>, end: write::End) {
        let written = length(output.written);
        let mut backing = output.into_uninit();
        let this = unsafe { backing.get_mut().assume_init_mut() };
        let work = unsafe { std::ptr::read(&this.work) };
        match &mut this.reservation {
            Reservation::Direct { home, slots } => {
                let home = unsafe { std::ptr::read(home) };
                let slots = *slots;
                match written.transfer().nonzero() {
                    Some(total) => this.begin_direct(home, slots, total, None, work, end),
                    None => {
                        this.writes.release_direct(home);
                        this.schedule.cancel_send(this.source);
                        apply_end(this.source, end);
                    }
                }
            }
            Reservation::Queued(queued) => {
                let (header, slots, queue, pending) =
                    G::into_inner(unsafe { std::ptr::read(queued) });
                let token = this.driver.region_token();
                let Some(len) = written.nonempty() else {
                    this.writes.headers.wake(header);
                    // SAFETY: this empty output still owns this exact unpublished reservation.
                    unsafe { Q::rollback(slots, queue, token) };
                    apply_end(this.source, end);
                    let sending = this.source.send_status();
                    if matches!(
                        writer::flow::unheld(&sending, this.send, pending).observe(&sending),
                        writer::flow::Flow::Clear,
                    ) {
                        this.schedule.cancel_send(this.source);
                    }
                    return;
                };
                // SAFETY: the original empty phase owns these slots; no second body remains.
                let first = unsafe { Q::prefix(slots, queue, token) };
                let cell = token.borrow_mut(&queue.pool.store.node(first).cell);
                cell.value.write((
                    Either::Left(listener::raw::Owned { slot: header, len }),
                    MaybeUninit::uninit(),
                ));
                unsafe {
                    queue.publish_initialized(
                        token,
                        first,
                        dope_net::link::egress::Geometry::new(len.transfer(), Q::PREFIX),
                        dope_net::link::egress::Resident::ZERO,
                    );
                }
                let _permit = work.commit();
                apply_end(this.source, end);
                this.pending.wake();
            }
        }
    }
}

pub mod raw {
    use super::*;

    /// # Safety
    /// Geometry describes this exact immutable body under Convert.
    /// Total is its wire length plus the initialized prefix in this output.
    pub unsafe fn publish_admitted<'out, 'a, 'w, 'd: 'a + 'w, ID, W, B, K, M, G, T>(
        output: slot::Occupied<
            'out,
            Output<'a, 'w, 'd, ID, W, B, K, M, reserve::Capacity<HEADER_CAPACITY>, G>,
        >,
        body: T,
        geometry: dope_net::link::egress::Geometry,
        total: transfer::NonZero,
        tag: K,
        end: write::End,
    ) -> Result<(), write::body::Failure>
    where
        ID: Identity,
        W: wire::Spec + 'w + 'd,
        B: data::raw::Payload<'d>,
        K: Copy,
        M: exec::Mode,
        G: bound::Bound,
        T: o3::mem::raw::Convert<B>,
    {
        let output = Output::stage(output, body);
        let charge = dope_net::link::egress::Charge::new(
            transfer::Len::from_nonzero(geometry.wire()).into(),
            geometry.resident().into(),
        );
        if let bound::Limit::AtMost(maximum, _) = G::LIMIT
            && charge.resident().get() > maximum
        {
            Output::reject(output);
            return Err(write::body::Failure::Bound { charge, maximum });
        }
        let written = length(output.written);
        Output::publish(output, written, geometry, total, tag, end);
        Ok(())
    }
}

fn apply_end<'w, 'd: 'w, ID: Identity, W: wire::Spec + 'w + 'd>(
    source: &mut types::Control<'w, 'd, ID, W>,
    end: write::End,
) {
    match end {
        write::End::Open => {}
        write::End::Shutdown => source.shutdown(),
        write::End::Close => source.close_after(),
    }
}
fn length(written: usize) -> memory::Len {
    // SAFETY: only this Output's checked Slice advances its initialized count.
    memory::Len::from(unsafe {
        bounded::raw::U32::<0, { memory::WRITE_BUF_CAP as u32 }>::from_proven(written as u32)
    })
}
