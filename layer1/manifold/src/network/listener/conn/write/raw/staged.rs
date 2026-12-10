use crate::network::{Setup, conn::setup::Native};
use std::{
    mem::{ManuallyDrop, MaybeUninit},
    ptr,
};

use dope_core::{driver::route::Identity, io::transfer};
use dope_net::link::egress::{
    Charge, Entries, Geometry, Resident, ResidentSize, WireBytes, WireError, data, load,
};
use o3::{
    buffer::{hold, resident::bound},
    mem::slot,
};

use crate::network::{
    conn::egress::{
        self,
        credit::{self, Access},
        exec, reserve,
    },
    listener::{
        conn::write::{self, End, HEADER_CAPACITY},
        writer::memory,
    },
    wire,
};

type Capacity = reserve::Capacity<HEADER_CAPACITY>;
type Measurement<'out, 'turn, 'a, 'w, 'd, ID, W, B, K, M, G, N> = (
    slot::Occupied<'out, Staged<'turn, 'a, 'w, 'd, ID, W, B, K, M, G, N, true>>,
    usize,
    hold::Charge,
);

#[repr(transparent)]
pub struct Staged<
    'turn,
    'a,
    'w,
    'd: 'a + 'w + 'turn,
    ID: Identity,
    W: wire::Spec + 'w + 'd,
    B: data::raw::Payload<'d>,
    K: Copy,
    M: exec::Mode,
    G: bound::Bound,
    N: Native<'d> = Setup<'d>,
    const MEASURED: bool = false,
>(ManuallyDrop<write::raw::Turn<'turn, 'a, 'w, 'd, ID, W, B, K, M, N, G>>);

/// # Safety
/// Both phases have identical layout. The destination owns the initialized fields and their destruction.
unsafe fn retype<T, U>(output: slot::Occupied<'_, T>) -> slot::Occupied<'_, U> {
    let place = ptr::from_mut(output.detach()).cast::<MaybeUninit<U>>();
    unsafe { slot::raw::Vacant::new(&mut *place).assume_init() }
}

impl<'w, 'd, ID, W, B, K, M, G, N, const MEASURED: bool> Drop
    for Staged<'_, '_, 'w, 'd, ID, W, B, K, M, G, N, MEASURED>
where
    N: Native<'d>,
    ID: Identity,
    W: wire::Spec + 'w + 'd,
    B: data::raw::Payload<'d>,
    K: Copy,
    M: exec::Mode,
    G: bound::Bound,
{
    fn drop(&mut self) {
        // SAFETY: this guard owns the body. The turn still owns the prefix and work.
        unsafe {
            self.0.drop_body();
            ManuallyDrop::drop(&mut self.0);
        }
    }
}

impl<'out, 'turn, 'a, 'w, 'd, ID, W, B, K, M, G, N> Staged<'turn, 'a, 'w, 'd, ID, W, B, K, M, G, N>
where
    N: Native<'d>,
    ID: Identity,
    W: wire::Spec + 'w + 'd,
    B: data::raw::Payload<'d>,
    K: Copy,
    M: exec::Mode,
    G: bound::Bound,
    'd: 'out,
{
    /// # Safety
    /// The staged guard transferred destruction of the body in this exact reservation.
    pub unsafe fn take_body<const LAZY: bool>(
        output: slot::Occupied<
            'out,
            write::raw::Turn<'turn, 'a, 'w, 'd, ID, W, B, K, M, N, G, LAZY>,
        >,
    ) -> slot::Occupied<'out, Self> {
        // SAFETY: both modes have the same layout. The body proves the original turn is bound.
        unsafe { retype(output) }
    }

    pub fn measure(
        mut output: slot::Occupied<'out, Self>,
    ) -> Measurement<'out, 'turn, 'a, 'w, 'd, ID, W, B, K, M, G, N> {
        let this = output.get_mut();
        // SAFETY: this phase owns the initialized body.
        let (charge, [observed]) = unsafe { this.extent() };
        this.0.charge.write(charge);
        // SAFETY: charge was installed in the original storage. Only its proof changed.
        let measured = unsafe { retype(output) };
        (measured, charge.bytes().get(), observed)
    }

    /// # Safety
    /// Geometry and total describe the exact body and initialized prefix in this reservation.
    pub unsafe fn try_commit(
        output: slot::Occupied<'_, Self>,
        geometry: Geometry,
        total: transfer::NonZero,
        tag: K,
        end: End,
    ) -> Result<(), egress::Failure> {
        let this = output.detach();
        let charge = Charge::new(
            transfer::Len::from_nonzero(geometry.wire()).into(),
            geometry.resident().into(),
        );
        if let Err(cause) = check_bound::<G>(charge) {
            unsafe { this.0.reject_body() };
            return Err(cause);
        }
        let written = memory::Len::from(this.0.written());
        // SAFETY: the caller supplied matching extents from the same body and prefix.
        unsafe { this.publish(written, geometry, total, tag, end) };
        Ok(())
    }
}

impl<'turn, 'a, 'w, 'd, ID, W, B, K, M, G, N, const MEASURED: bool>
    Staged<'turn, 'a, 'w, 'd, ID, W, B, K, M, G, N, MEASURED>
where
    N: Native<'d>,
    ID: Identity,
    W: wire::Spec + 'w + 'd,
    B: data::raw::Payload<'d>,
    K: Copy,
    M: exec::Mode,
    G: bound::Bound,
{
    pub fn clear<'out, const LAZY: bool>(
        mut output: slot::Occupied<'out, Self>,
    ) -> slot::Occupied<'out, write::raw::Turn<'turn, 'a, 'w, 'd, ID, W, B, K, M, N, G, LAZY>> {
        // SAFETY: the current phase releases the initialized body exactly once.
        unsafe { output.get_mut().0.drop_body() };
        // SAFETY: both modes have the same layout and retain the bound prefix.
        unsafe { retype(output) }
    }

    pub fn try_publish(
        output: slot::Occupied<'_, Self>,
        tag: K,
        end: End,
    ) -> Result<(), egress::Failure> {
        use egress::{Cause, Failure};

        let this = output.detach();
        let charge = if MEASURED {
            // SAFETY: measure constructed the initialized charge proof.
            unsafe { this.0.charge.assume_init() }
        } else {
            // SAFETY: this phase owns its initialized body.
            unsafe { this.extent::<0>().0 }
        };
        let cause = 'publish: {
            if let Err(cause) = check_bound::<G>(charge) {
                break 'publish cause;
            }
            let geometry = match charge.try_geometry() {
                Ok(geometry) => geometry,
                Err(load::Error::Empty(_)) => {
                    // SAFETY: release the staged body, then consume the unpublished prefix.
                    unsafe {
                        this.0.drop_body();
                        drop(this.0.settle::<true, 0>(end, []));
                    }
                    return Ok(());
                }
                Err(cause) => break 'publish Failure::Mismatch(Cause::Payload(cause)),
            };
            let written = memory::Len::from(this.0.written());
            let total = match geometry.wire().checked_add(written.transfer()) {
                Ok(total) => total,
                Err(cause) => {
                    break 'publish Failure::Mismatch(Cause::Wire(WireError::Total(cause)));
                }
            };
            // SAFETY: these extents describe this reservation's initialized body and prefix.
            unsafe { this.publish(written, geometry, total, tag, end) };
            return Ok(());
        };
        // SAFETY: rejection returns the reservation and work before destroying their body.
        unsafe { this.0.reject_body() };
        Err(cause)
    }

    /// # Safety
    /// The staged phase owns an initialized body in this turn.
    unsafe fn extent<const COUNT: usize>(&mut self) -> (Charge, [hold::Charge; COUNT])
    where
        [hold::Charge; COUNT]: From<hold::Charge>,
    {
        let turn = &mut *self.0;
        match unsafe { turn.reservation.ready() } {
            write::raw::Storage::Direct => {
                let frame =
                    unsafe { memory::raw::DirectSlot::flight(&mut turn.native.state.send.home) };
                extent(&unsafe { frame.source.assume_init_ref() }.0)
            }
            write::raw::Storage::Queued(queued) => {
                let last = G::get_mut(queued).1.get().1;
                extent(&unsafe { turn.queued_body(last).assume_init_ref() }.0)
            }
        }
    }

    /// # Safety
    /// The initialized body and prefix match the extents and destruction is disarmed.
    unsafe fn publish(
        &mut self,
        written: memory::Len,
        geometry: Geometry,
        total: transfer::NonZero,
        tag: K,
        end: End,
    ) {
        let turn = &mut *self.0;
        let work = unsafe { ptr::read(&turn.work) };
        let (native, schedule, driver) =
            (&mut *turn.native, &mut *turn.schedule, &mut *turn.driver);
        match unsafe { turn.reservation.ready() } {
            write::raw::Storage::Direct => {
                credit::Lane::new(*turn.queue).cancel(driver.region_token());
                let flight =
                    unsafe { memory::raw::DirectSlot::flight(&mut native.state.send.home) };
                unsafe { flight.source.assume_init_mut() }.1.write(tag);
                flight.position.write(B::Position::default());
                // SAFETY: the original reservation owns this body and open source.
                unsafe {
                    memory::raw::DirectSlot::start(
                        native,
                        turn.arena,
                        memory::raw::Lengths::pair(total, written, geometry.wire()),
                        driver,
                        schedule,
                        work,
                        end,
                    );
                }
            }
            write::raw::Storage::Queued(queued) => {
                let (header, slots, _) = G::into_inner(unsafe { ptr::read(queued) });
                let (first, second, bounds) = slots.into_inner();
                let queue = *turn.queue;
                let token = driver.region_token();
                let prefix = <Capacity as reserve::Geometry>::PREFIX;
                let rest = Resident::new(bounds.body() - geometry.resident().raw());
                match written.nonempty() {
                    Some(len) => unsafe {
                        write::raw::queue_prefix::<Capacity, _, _, M>(
                            token, queue, first, header, len,
                        )
                    },
                    None => {
                        turn.arena.headers.wake(header);
                        queue.rollback_one(token, first, prefix);
                    }
                }
                let node = queue.pool.store.node(second);
                let cell = token.borrow_mut(&node.cell);
                unsafe {
                    cell.value.assume_init_mut().1.write(tag);
                    queue.publish(token, second, node, geometry);
                }
                if rest != Resident::ZERO {
                    let lane = credit::Lane::new(queue);
                    credit::Ready::refund(
                        token,
                        lane,
                        lane.account(),
                        credit::Amount::new(Entries::new(0), rest),
                    );
                }
                write::raw::queue_commit(native, work, end);
            }
        }
    }
}

fn check_bound<G: bound::Bound>(charge: Charge) -> Result<(), egress::Failure> {
    if let bound::Limit::AtMost(maximum, _) = G::LIMIT
        && charge.resident().get() > maximum
    {
        return Err(egress::Failure::Bound { charge, maximum });
    }
    Ok(())
}

fn extent<'d, const COUNT: usize>(
    body: &impl data::raw::Payload<'d>,
) -> (Charge, [hold::Charge; COUNT])
where
    [hold::Charge; COUNT]: From<hold::Charge>,
{
    if COUNT == 0 {
        return (body.extent::<true>(), hold::Charge::default().into());
    }
    let (wire, charge) = body.measure::<true>();
    (
        Charge::new(
            WireBytes::new(wire),
            ResidentSize::new(charge.resident_bytes),
        ),
        charge.into(),
    )
}
