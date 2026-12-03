use crate::network::conn::egress::credit;
use crate::network::{
    conn::{
        egress::{
            self, exec,
            reserve::{self, error::Full},
        },
        pool::{self, pending},
        slot::{transmit::outcome, types},
    },
    listener::{
        self, Queue,
        conn::{
            Ctx,
            write::{Deferred, End, HEADER_CAPACITY, Reject, body, direct, error},
        },
        writer::{
            deadline, flow,
            memory::{
                self,
                direct::{Direct, Progress, advance_send},
            },
            state,
        },
    },
    wire,
};
use dope_core::{
    driver::{self, retained::flight, route::Identity, schedule::app},
    io::transfer,
};
use dope_net::link::egress::{
    Charge, Credit, Geometry, Resident, ResidentSize, WireBytes, WireError, data, load,
};
use o3::base::Either;
use o3::{
    base::num::bounded,
    buffer::{hold, resident::bound, write},
    mem::{self, slot},
};
use std::{
    mem::{ManuallyDrop, MaybeUninit, forget},
    pin, ptr, task,
};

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
    const OWNED: bool = false,
    const MEASURED: bool = false,
    S = MaybeUninit<Charge>,
> {
    source: &'a mut types::Control<'w, 'd, ID, W>,
    send: &'a mut state::Send<'d, B, K>,
    schedule: &'a mut deadline::Schedule<'d, ID>,
    writes: &'a mut memory::Arena<'d, ID, B, K>,
    pending: pending::Handle<'a, 'd, ID>,
    driver: &'a mut driver::Local<'d>,
    work: app::Lease<'a, 'd>,
    reservation: ManuallyDrop<Reservation<'a, 'd, ID, B, K, M, Q, G>>,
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
        slots: &'a flight::raw::Slots<'d, ID>,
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
    S,
    const OWNED: bool,
    const MEASURED: bool,
> Drop for Output<'a, 'w, 'd, ID, W, B, K, M, Q, G, OWNED, MEASURED, S>
{
    fn drop(&mut self) {
        unsafe { self.discard() };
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
> Output<'a, 'w, 'd, ID, W, B, K, M, reserve::Capacity<HEADER_CAPACITY>, M::Bound>
{
    pub fn try_new<'out, 'ctx>(
        context: &'a mut Ctx<'ctx, 'w, 'd, ID, W, B, K, M>,
        driver: &'a mut driver::Local<'d>,
        output: &'out mut MaybeUninit<Self>,
    ) -> Result<slot::Occupied<'out, Self>, error::Admission>
    where
        for<'mode> reserve::Capacity<HEADER_CAPACITY>: TryFrom<&'mode listener::Reserve<M>>,
    {
        Self::prepare(context, driver, output, MaybeUninit::uninit())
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
        reserve::Prefix<HEADER_CAPACITY>,
        bound::AtMost<0>,
        false,
        false,
        (),
    >
{
    pub fn try_prefix<'out, 'ctx>(
        context: &'a mut Ctx<'ctx, 'w, 'd, ID, W, B, K, M>,
        driver: &'a mut driver::Local<'d>,
        output: &'out mut MaybeUninit<Self>,
    ) -> Result<slot::Occupied<'out, Self>, error::Admission> {
        Self::prepare(context, driver, output, ())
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
    S,
> Output<'a, 'w, 'd, ID, W, B, K, M, Q, G, false, false, S>
{
    fn prepare<'out, 'ctx>(
        context: &'a mut Ctx<'ctx, 'w, 'd, ID, W, B, K, M>,
        driver: &'a mut driver::Local<'d>,
        output: &'out mut MaybeUninit<Self>,
        phase: S,
    ) -> Result<slot::Occupied<'out, Self>, error::Admission>
    where
        for<'mode> Q: TryFrom<&'mode listener::Reserve<M>>,
    {
        use error::Admission;
        use memory::Claim;

        let Some(work) = context.work.lease() else {
            context.source.io().wake_target().wake();
            return Err(Admission::Deferred(Deferred::Turn));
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
        let physical = pool::Physical::bind(source.key());
        let queued = queue.pending();
        let direct = body::claim_direct::<ID, W, B, K, M>(
            source,
            &state.send,
            writes,
            queue,
            queued,
            physical,
            target,
            driver.region_token(),
        );
        let reserved = match direct {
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
                            .then_some(Deferred::OrderedDrain),
                        direct::Deferred::Capacity => Some(Deferred::Capacity),
                    };
                    credit::Lane::new(queue).cancel(driver.region_token());
                    let Some(cause) = cause else {
                        return Err(Admission::Rejected(Reject::Header));
                    };
                    schedule.ensure_send(source, driver.driver_ref().clock().now());
                    return Err(Admission::Deferred(cause));
                };
                writes.cancel_direct(physical, target);
                let header = match unsafe { writes.headers.claim(header, target) } {
                    Claim::Acquired(header) => header,
                    Claim::Waiting => {
                        credit::Lane::new(queue).cancel(driver.region_token());
                        schedule.ensure_send(source, driver.driver_ref().clock().now());
                        return Err(Admission::Deferred(Deferred::Capacity));
                    }
                };
                if Q::CHECK_LANE
                    && !credit::Lane::new(queue)
                        .account()
                        .fits(credit::Queued::new(Q::ENTRIES, bounds.resident()).amount())
                {
                    writes.headers.wake(header);
                    credit::Lane::new(queue).cancel(driver.region_token());
                    let sending = source.send_status();
                    if matches!(
                        flow::current(&sending, &state.send, queued),
                        flow::Flow::Clear,
                    ) {
                        schedule.cancel_send(source);
                    }
                    return Err(Admission::Rejected(Reject::Geometry(Full::Lane(
                        Credit::new(Q::ENTRIES.into_credit(), bounds.resident()),
                    ))));
                }
                let now = driver.driver_ref().clock().now();
                let reserved = match queue.poll_reserve(driver.region_token(), bounds, target) {
                    task::Poll::Ready(Ok(slots)) => slots,
                    task::Poll::Ready(Err(cause)) => {
                        writes.headers.wake(header);
                        let sending = source.send_status();
                        if matches!(
                            flow::current(&sending, &state.send, queued),
                            flow::Flow::Clear,
                        ) {
                            schedule.cancel_send(source);
                        }
                        return Err(Admission::Rejected(Reject::Geometry(Full::Admission(
                            cause,
                        ))));
                    }
                    task::Poll::Pending => {
                        writes.headers.wake(header);
                        schedule.ensure_send(source, now);
                        return Err(Admission::Deferred(Deferred::Capacity));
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
            reservation: ManuallyDrop::new(reserved),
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
    S,
    const OWNED: bool,
    const MEASURED: bool,
> Output<'a, 'w, 'd, ID, W, B, K, M, Q, G, OWNED, MEASURED, S>
{
    /// # Safety
    /// OWNED identifies initialized payload custody in this reservation.
    /// After destruction, replace the phase or consume the output without dropping it again.
    unsafe fn discard(&mut self) {
        if OWNED {
            match &mut *self.reservation {
                Reservation::Direct { home, .. } => {
                    let frame = unsafe { &mut *home.home.as_ref().get() };
                    unsafe { frame.source.assume_init_drop() };
                }
                Reservation::Queued(queued) => {
                    let (_, slots, queue, _) = G::get_mut(queued);
                    let value = &queue.pool.store.node(Q::last(slots)).cell;
                    let cell = self.driver.region_token().borrow_mut(value);
                    unsafe { cell.value.assume_init_drop() };
                }
            }
        }
    }

    fn abandon(&mut self) {
        let reserved = unsafe { ptr::read(&*self.reservation) };
        match reserved {
            Reservation::Direct { home, .. } => {
                self.writes.release(home);
                self.schedule.cancel_send(self.source);
            }
            Reservation::Queued(queued) => {
                let (header, slots, queue, pending) = G::into_inner(queued);
                self.writes.headers.wake(header);
                // SAFETY: these are this output's unpublished slots and charged credit.
                // The same exclusive output loan keeps rejected payloads valid until Drop.
                unsafe { Q::rollback(slots, queue, self.driver.region_token()) };
                if matches!(
                    flow::unheld(&self.source.send_status(), self.send, pending)
                        .observe(&self.source.send_status()),
                    flow::Flow::Clear
                ) {
                    self.schedule.cancel_send(self.source);
                }
            }
        }
    }

    fn begin_direct(
        &mut self,
        home: memory::raw::DirectSlot<'d, B, K>,
        slots: &flight::raw::Slots<'d, ID>,
        total: transfer::NonZero,
        body: Option<transfer::NonZero>,
        work: app::Lease<'a, 'd>,
        end: End,
    ) {
        self.send.begin(Direct {
            home,
            body,
            progress: Progress::new(total),
        });
        self.schedule
            .ensure_send(self.source, self.driver.driver_ref().clock().now());
        let progress = advance_send(self.source, self.send, slots, self.pending, self.driver);
        let _permit = work.commit();
        apply_end(self.source, end);
        if !matches!(progress, outcome::Progress::Submitted) {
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
    S,
    const OWNED: bool,
    const MEASURED: bool,
> Output<'a, 'w, 'd, ID, W, B, K, M, Q, G, OWNED, MEASURED, S>
{
    pub fn written(&self) -> bounded::raw::U32<0, { HEADER_CAPACITY as u32 }> {
        // SAFETY: only this Output's checked Slice advances its initialized count.
        unsafe { bounded::raw::U32::from_proven(self.written as u32) }
    }

    pub fn truncate(&mut self, len: usize) {
        self.written = self.written.min(len);
    }

    pub fn header(&mut self) -> write::raw::Slice<'_, &mut usize> {
        let bytes = match &mut *self.reservation {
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
                    pin::Pin::new_unchecked(&mut *header.entry.cast::<memory::Header>().as_ptr())
                        .project()
                        .bytes
                }
            }
        };
        unsafe { write::raw::Slice::from_parts(bytes, &mut self.written) }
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
> Output<'a, 'w, 'd, ID, W, B, K, M, reserve::Capacity<HEADER_CAPACITY>, G>
{
    /// # Safety
    /// Geometry describes this exact immutable body under Convert.
    /// Total is its wire length plus the initialized prefix in this output.
    pub unsafe fn try_commit<'out, T: mem::raw::Convert<B>>(
        output: slot::Occupied<'out, Self>,
        body: T,
        geometry: Geometry,
        total: transfer::NonZero,
        tag: K,
        end: End,
    ) -> Result<(), body::Failure> {
        let output = Output::stage(output, body);
        let charge = Charge::new(
            transfer::Len::from_nonzero(geometry.wire()).into(),
            geometry.resident().into(),
        );
        if let bound::Limit::AtMost(maximum, _) = G::LIMIT
            && charge.resident().get() > maximum
        {
            Output::reject(output);
            return Err(body::Failure::Bound { charge, maximum });
        }
        let written = memory::Len::from(output.written());
        Output::publish(output, written, geometry, total, tag, end);
        Ok(())
    }

    pub fn stage<'out, T: mem::raw::Convert<B>>(
        output: slot::Occupied<'out, Self>,
        body: T,
    ) -> slot::Occupied<
        'out,
        Output<'a, 'w, 'd, ID, W, B, K, M, reserve::Capacity<HEADER_CAPACITY>, G, true>,
    > {
        let mut backing = output.into_uninit();
        let pointer = backing.get_mut().as_mut_ptr();
        let this = unsafe { &mut *pointer };
        match &mut *this.reservation {
            Reservation::Direct { home, .. } => {
                let frame = unsafe { &mut *home.home.as_ref().get() };
                frame
                    .source
                    .write((mem::raw::Convert::into(body), MaybeUninit::uninit()));
            }
            Reservation::Queued(queued) => {
                let (_, slots, queue, _) = G::get_mut(queued);
                let second = slots.1;
                let cell = this
                    .driver
                    .region_token()
                    .borrow_mut(&queue.pool.store.node(second).cell);
                cell.value.write((
                    Either::Right(mem::raw::Convert::into(body)),
                    MaybeUninit::uninit(),
                ));
            }
        }
        // SAFETY: the body is initialized; only the const ownership proof changes.
        forget(backing);
        unsafe {
            slot::raw::Vacant::new(&mut *pointer.cast::<MaybeUninit<
                Output<'a, 'w, 'd, ID, W, B, K, M, reserve::Capacity<HEADER_CAPACITY>, G, true>,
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
    const MEASURED: bool,
> Output<'a, 'w, 'd, ID, W, B, K, M, reserve::Capacity<HEADER_CAPACITY>, G, true, MEASURED>
{
    pub fn clear<'out>(
        output: slot::Occupied<'out, Self>,
    ) -> slot::Occupied<
        'out,
        Output<'a, 'w, 'd, ID, W, B, K, M, reserve::Capacity<HEADER_CAPACITY>, G>,
    > {
        let mut backing = output.into_uninit();
        let pointer = backing.get_mut().as_mut_ptr();
        let this = unsafe { &mut *pointer };
        unsafe { this.discard() };
        // SAFETY: payload custody has ended; only the const phase proofs change.
        forget(backing);
        unsafe {
            slot::raw::Vacant::new(&mut *pointer.cast::<MaybeUninit<
                Output<'a, 'w, 'd, ID, W, B, K, M, reserve::Capacity<HEADER_CAPACITY>, G>,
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
> Output<'a, 'w, 'd, ID, W, B, K, M, reserve::Capacity<HEADER_CAPACITY>, G, true>
{
    pub fn measure<'out>(
        mut output: slot::Occupied<'out, Self>,
    ) -> (
        slot::Occupied<
            'out,
            Output<'a, 'w, 'd, ID, W, B, K, M, reserve::Capacity<HEADER_CAPACITY>, G, true, true>,
        >,
        usize,
        hold::Charge,
    ) {
        use data::raw::Payload;

        let this = output.get_mut();
        let (wire, observed) = match &mut *this.reservation {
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
        let charge = Charge::new(
            WireBytes::new(wire),
            ResidentSize::new(observed.resident_bytes),
        );
        let mut backing = output.into_uninit();
        let pointer = backing.get_mut().as_mut_ptr();
        unsafe { &mut *pointer }.phase.write(charge);
        // SAFETY: the charge is initialized; both repr(C) phases have identical fields.
        forget(backing);
        let measured = unsafe {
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
                    true,
                    true,
                >,
            >>())
            .assume_init()
        };
        (measured, wire, observed)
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
    const MEASURED: bool,
> Output<'a, 'w, 'd, ID, W, B, K, M, reserve::Capacity<HEADER_CAPACITY>, G, true, MEASURED>
{
    fn reject(output: slot::Occupied<'_, Self>) {
        let mut backing = output.into_uninit();
        let this = unsafe { backing.get_mut().assume_init_mut() };
        let work = unsafe { ptr::read(&this.work) };
        let target = match &mut *this.reservation {
            Reservation::Direct { home, .. } => Either::Left(home.home),
            Reservation::Queued(queued) => {
                let (_, slots, queue, _) = G::get_mut(queued);
                let pool = queue.pool;
                Either::Right(&pool.store.node(slots.1).cell)
            }
        };
        // SAFETY: the same Root and Token0 loan excludes reuse after free/credit publication.
        // Native reservation and Work return precede the rejected payload destructor.
        this.abandon();
        drop(work);
        match target {
            Either::Left(home) => {
                let frame = unsafe { &mut *home.as_ref().get() };
                unsafe { frame.source.assume_init_drop() };
            }
            Either::Right(value) => {
                let cell = this.driver.region_token().borrow_mut(value);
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
    G: bound::Bound,
    const MEASURED: bool,
> Output<'a, 'w, 'd, ID, W, B, K, M, reserve::Capacity<HEADER_CAPACITY>, G, true, MEASURED>
{
    pub fn try_publish(
        mut output: slot::Occupied<'_, Self>,
        tag: K,
        end: End,
    ) -> Result<(), body::Failure> {
        use crate::network::listener::conn::write::{body::Failure, error::Cause};

        let charge = if MEASURED {
            // SAFETY: only measure constructs this initialized phase.
            unsafe { output.phase.assume_init() }
        } else {
            let this = output.get_mut();
            match &mut *this.reservation {
                Reservation::Direct { home, .. } => {
                    let frame = unsafe { &*home.home.as_ref().get() };
                    Charge::of(&unsafe { frame.source.assume_init_ref() }.0)
                }
                Reservation::Queued(queued) => {
                    let (_, slots, queue, _) = G::get_mut(queued);
                    let second = slots.1;
                    let cell = this
                        .driver
                        .region_token()
                        .borrow_mut(&queue.pool.store.node(second).cell);
                    Charge::of(&unsafe { cell.value.assume_init_ref() }.0)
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
            Err(load::Error::Empty(_)) => {
                <Output<'a, 'w, 'd, ID, W, B, K, M, reserve::Capacity<HEADER_CAPACITY>, G>>::finish(
                    Self::clear(output),
                    end,
                );
                return Ok(());
            }
            Err(cause) => {
                Self::reject(output);
                return Err(Failure::Mismatch(Cause::Payload(cause)));
            }
        };
        let written = memory::Len::from(output.written());
        let total = match geometry.wire().checked_add(written.transfer()) {
            Ok(total) => total,
            Err(cause) => {
                Self::reject(output);
                return Err(Failure::Mismatch(Cause::Wire(WireError::Total(cause))));
            }
        };
        Self::publish(output, written, geometry, total, tag, end);
        Ok(())
    }

    fn publish(
        output: slot::Occupied<'_, Self>,
        written: memory::Len,
        geometry: Geometry,
        total: transfer::NonZero,
        tag: K,
        end: End,
    ) {
        let mut backing = output.into_uninit();
        let this = unsafe { backing.get_mut().assume_init_mut() };
        let work = unsafe { ptr::read(&this.work) };
        match &mut *this.reservation {
            Reservation::Direct { home, slots } => {
                let home = unsafe { ptr::read(home) };
                let slots = *slots;
                let flight = unsafe { &mut *home.home.as_ref().get() };
                unsafe { flight.source.assume_init_mut() }.1.write(tag);
                flight.position.write(B::Position::default());
                this.begin_direct(home, slots, total, Some(geometry.wire()), work, end);
            }
            Reservation::Queued(queued) => {
                let (header, (first, second, bounds), queue, _) =
                    G::into_inner(unsafe { ptr::read(queued) });
                let token = this.driver.region_token();
                let prefix = <reserve::Capacity<HEADER_CAPACITY> as reserve::Geometry>::PREFIX;
                let rest = Resident::new(bounds.body() - geometry.resident().raw());
                match written.nonempty() {
                    Some(len) => {
                        let cell = token.borrow_mut(&queue.pool.store.node(first).cell);
                        cell.value.write((
                            Either::Left(listener::raw::Owned { slot: header, len }),
                            MaybeUninit::uninit(),
                        ));
                        unsafe {
                            queue.publish(
                                token,
                                first,
                                Geometry::new(len.transfer(), prefix),
                                Resident::ZERO,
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
                unsafe { queue.publish(token, second, geometry, rest) };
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
    S,
> Output<'a, 'w, 'd, ID, W, B, K, M, Q, G, false, false, S>
{
    pub fn finish_wake(output: slot::Occupied<'_, Self>, end: End) {
        let target = output.source.io().wake_target();
        Self::finish(output, end);
        target.wake();
    }

    pub fn finish(output: slot::Occupied<'_, Self>, end: End) {
        let written = memory::Len::from(output.written());
        let mut backing = output.into_uninit();
        let this = unsafe { backing.get_mut().assume_init_mut() };
        let work = unsafe { ptr::read(&this.work) };
        match &mut *this.reservation {
            Reservation::Direct { home, slots } => {
                let home = unsafe { ptr::read(home) };
                let slots = *slots;
                match written.transfer().nonzero() {
                    Some(total) => this.begin_direct(home, slots, total, None, work, end),
                    None => {
                        this.writes.release(home);
                        this.schedule.cancel_send(this.source);
                        apply_end(this.source, end);
                    }
                }
            }
            Reservation::Queued(queued) => {
                let (header, slots, queue, pending) = G::into_inner(unsafe { ptr::read(queued) });
                let token = this.driver.region_token();
                let Some(len) = written.nonempty() else {
                    this.writes.headers.wake(header);
                    // SAFETY: this empty output still owns this exact unpublished reservation.
                    unsafe { Q::rollback(slots, queue, token) };
                    apply_end(this.source, end);
                    let sending = this.source.send_status();
                    if matches!(
                        flow::current(&sending, this.send, pending),
                        flow::Flow::Clear,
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
                    queue.publish(
                        token,
                        first,
                        Geometry::new(len.transfer(), Q::PREFIX),
                        Resident::ZERO,
                    );
                }
                let _permit = work.commit();
                apply_end(this.source, end);
                this.pending.wake();
            }
        }
    }
}

fn apply_end<'w, 'd: 'w, ID: Identity, W: wire::Spec + 'w + 'd>(
    source: &mut types::Control<'w, 'd, ID, W>,
    end: End,
) {
    match end {
        End::Open => {}
        End::Shutdown => source.shutdown(),
        End::Close => source.close_after(),
    }
}
