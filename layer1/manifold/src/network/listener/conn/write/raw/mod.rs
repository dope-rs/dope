use crate::network::listener::conn::write::{Deferred, End, HEADER_CAPACITY, error};
use crate::network::{
    conn::egress::{self, exec, reserve},
    listener::{self, conn::Ctx, writer::memory},
    wire,
};
use dope_core::{
    driver::{self, route::Identity, schedule::app},
    io::transfer,
};
use dope_net::link::egress::{Charge, Geometry, ResidentSize, WireBytes, WireError, data, load};
use o3::{
    base::{Either, num::bounded},
    buffer::{hold, resident::bound, write},
    mem::{self, slot},
};
use std::{
    mem::{ManuallyDrop, MaybeUninit},
    ptr,
};

mod claim;
mod writer;
use claim::Claim;
use writer::Writer;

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
    writer: Writer<'a, 'w, 'd, ID, W, B, K>,
    work: app::Lease<'a, 'd>,
    reservation: ManuallyDrop<Claim<'a, 'd, ID, B, K, M, Q, G>>,
    written: usize,
    phase: S,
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
        if OWNED {
            // SAFETY: the staged body is initialized in this phase.
            unsafe { self.reservation.discard(self.writer.driver) };
        }
        // SAFETY: Drop exclusively consumes the same unpublished reservation.
        unsafe { self.reservation.abandon(&mut self.writer) };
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
    pub fn finish_wake(output: slot::Occupied<'_, Self>, end: End) {
        let target = output.writer.source.io().wake_target();
        Self::finish(output, end);
        target.wake();
    }

    pub fn finish(output: slot::Occupied<'_, Self>, end: End) {
        let written = memory::Len::from(output.written());
        let mut backing = output.into_uninit();
        // SAFETY: the occupied owner transferred its initialized backing and sole work lease.
        let this = unsafe { backing.get_mut().assume_init_mut() };
        let work = unsafe { ptr::read(&this.work) };
        // SAFETY: this empty-body phase owns the unpublished prefix.
        unsafe {
            this.reservation
                .finish(&mut this.writer, work, written, end)
        };
    }

    fn prepare<'out, 'ctx>(
        context: &'a mut Ctx<'ctx, 'w, 'd, ID, W, B, K, M>,
        driver: &'a mut driver::Local<'d>,
        output: &'out mut MaybeUninit<Self>,
        phase: S,
    ) -> Result<slot::Occupied<'out, Self>, error::Admission>
    where
        for<'mode> Q: TryFrom<&'mode listener::Reserve<M>>,
    {
        let Some(work) = context.work.lease() else {
            context.source.io().wake_target().wake();
            return Err(error::Admission::Deferred(Deferred::Turn));
        };
        let Some(schedule) = context.schedule.as_deref_mut() else {
            return Err(error::Admission::Closed);
        };
        if context.source.send_status().is_closed() {
            return Err(error::Admission::Closed);
        }
        let mut writer = Writer {
            source: &mut *context.source,
            send: &mut context.state.send,
            schedule,
            writes: &mut *context.writes,
            pending: context.pending,
            driver,
        };
        let reserved = writer.reserve::<M, Q, G>(context.slots, context.queue)?;
        Ok(slot::raw::Vacant::new(output).insert(Self {
            writer,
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
    pub fn written(&self) -> bounded::raw::U32<0, { HEADER_CAPACITY as u32 }> {
        // SAFETY: only this Output's checked Slice advances its initialized count.
        unsafe { bounded::raw::U32::from_proven(self.written as u32) }
    }

    pub fn truncate(&mut self, len: usize) {
        self.written = self.written.min(len);
    }

    pub fn header(&mut self) -> write::raw::Slice<'_, &mut usize> {
        // SAFETY: the exclusive reservation retains the fixed header and its initialized count.
        unsafe { write::raw::Slice::from_parts(self.reservation.header(), &mut self.written) }
    }

    unsafe fn transition<'out, const NEXT_OWNED: bool, const NEXT_MEASURED: bool>(
        mut backing: slot::raw::Vacant<'out, Self>,
    ) -> slot::Occupied<'out, Output<'a, 'w, 'd, ID, W, B, K, M, Q, G, NEXT_OWNED, NEXT_MEASURED, S>>
    {
        // SAFETY: the caller has changed custody in place. Both repr(C) types
        // have the same fields; only the two compile-time phase proofs change.
        let pointer = backing.get_mut().as_mut_ptr().cast();
        unsafe { slot::raw::Vacant::new(&mut *pointer).assume_init() }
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
    ) -> Result<(), egress::Failure> {
        let output = Output::stage(output, body);
        let charge = Charge::new(
            transfer::Len::from_nonzero(geometry.wire()).into(),
            geometry.resident().into(),
        );
        if let bound::Limit::AtMost(maximum, _) = G::LIMIT
            && charge.resident().get() > maximum
        {
            Output::reject(output);
            return Err(egress::Failure::Bound { charge, maximum });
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
        let this = unsafe { backing.get_mut().assume_init_mut() };
        this.reservation.stage(this.writer.driver, body);
        // SAFETY: the stored payload is now initialized and unmeasured.
        unsafe { Self::transition(backing) }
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
            Claim::Direct { home, .. } => {
                let frame = unsafe { &*home.home.as_ref().get() };
                let body = &unsafe { frame.source.assume_init_ref() }.0;
                (body.len(), body.charge())
            }
            Claim::Queued(queued) => {
                let (_, slots, queue, _) = G::get_mut(queued);
                let second = slots.1;
                let cell = this
                    .writer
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
        output.get_mut().phase.write(charge);
        // SAFETY: this same backing retains the staged body and its initialized charge.
        let measured = unsafe { Self::transition(output.into_uninit()) };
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
    pub fn clear<'out>(
        output: slot::Occupied<'out, Self>,
    ) -> slot::Occupied<
        'out,
        Output<'a, 'w, 'd, ID, W, B, K, M, reserve::Capacity<HEADER_CAPACITY>, G>,
    > {
        let mut backing = output.into_uninit();
        let this = unsafe { backing.get_mut().assume_init_mut() };
        // SAFETY: this phase owns the initialized payload; clearing releases it once.
        unsafe {
            this.reservation.discard(this.writer.driver);
            Self::transition(backing)
        }
    }

    fn reject(output: slot::Occupied<'_, Self>) {
        let mut backing = output.into_uninit();
        // SAFETY: the occupied owner transferred its initialized backing and sole work lease.
        let this = unsafe { backing.get_mut().assume_init_mut() };
        let work = unsafe { ptr::read(&this.work) };
        let target = match &mut *this.reservation {
            Claim::Direct { home, .. } => Either::Left(home.home),
            Claim::Queued(queued) => {
                let (_, slots, queue, _) = G::get_mut(queued);
                let pool = queue.pool;
                Either::Right(&pool.store.node(slots.1).cell)
            }
        };
        // SAFETY: the same Root and Token0 loan excludes reuse after free/credit publication.
        // Native reservation and Work return precede the rejected payload destructor.
        unsafe { this.reservation.abandon(&mut this.writer) };
        drop(work);
        match target {
            Either::Left(home) => {
                let frame = unsafe { &mut *home.as_ref().get() };
                unsafe { frame.source.assume_init_drop() };
            }
            Either::Right(value) => {
                let cell = this.writer.driver.region_token().borrow_mut(value);
                unsafe { cell.value.assume_init_drop() };
            }
        }
    }

    pub fn try_publish(
        mut output: slot::Occupied<'_, Self>,
        tag: K,
        end: End,
    ) -> Result<(), egress::Failure> {
        use crate::network::conn::egress::{Cause, Failure};

        let charge = if MEASURED {
            // SAFETY: only measure constructs this initialized phase.
            unsafe { output.phase.assume_init() }
        } else {
            let this = output.get_mut();
            match &mut *this.reservation {
                Claim::Direct { home, .. } => {
                    let frame = unsafe { &*home.home.as_ref().get() };
                    Charge::of(&unsafe { frame.source.assume_init_ref() }.0)
                }
                Claim::Queued(queued) => {
                    let (_, slots, queue, _) = G::get_mut(queued);
                    let second = slots.1;
                    let cell = this
                        .writer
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
        // SAFETY: the occupied owner transferred its initialized backing and sole work lease.
        let this = unsafe { backing.get_mut().assume_init_mut() };
        let work = unsafe { ptr::read(&this.work) };
        // SAFETY: the staged body and complete length have been admitted.
        unsafe {
            this.reservation
                .publish(&mut this.writer, work, written, geometry, total, tag, end)
        };
    }
}
