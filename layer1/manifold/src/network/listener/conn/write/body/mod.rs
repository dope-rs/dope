use o3::base::Either;
use std::task;

use dope_core::driver::{self, retained::flight, route::Identity, schedule::{app, clock, ready}};
use dope_net::link::egress::data;
use o3::{base::cell::region, buffer::resident::bound};

use crate::network::{
    connection::{
        egress::{self, credit, exec, metadata::pool::store::index::Index, reserve::{self, exact}},
        pool::{self, pending},
        slot::{transmit, types},
    },
    listener::{
        conn::{Queue, write::{self, direct, error}},
        writer::{self, deadline, memory},
    },
    wire,
};

pub enum Failure {
    Payload(dope_net::link::egress::load::Error),
    Capacity(write::Reject),
    Mismatch(error::Cause),
    Reserve(exact::Failure),
    Bound { charge: dope_net::link::egress::Charge, maximum: usize },
}

pub fn prepare<'d, B, G>(
    value: B,
) -> Result<egress::NonEmpty<B, G>, o3::mem::Rejected<B, Failure>>
where
    B: data::raw::Payload<'d>,
    G: bound::Bound,
{
    let charge = dope_net::link::egress::Charge::of(&value);
    if let bound::Limit::AtMost(maximum, _) = G::LIMIT
        && charge.resident().get() > maximum
    {
        return Err(o3::mem::Rejected::new(value, Failure::Bound { charge, maximum }));
    }
    match charge.try_geometry() {
        Ok(geometry) => Ok(egress::NonEmpty::new(
            value, geometry.wire(), geometry.resident(),
        )),
        Err(cause) => Err(o3::mem::Rejected::new(
            value, Failure::Mismatch(error::Cause::Payload(cause)),
        )),
    }
}


pub(super) fn claim_direct<'w, 'd: 'w, ID: Identity, W, B, K, M>(
    source: &types::Control<'w, 'd, ID, W>,
    send: &writer::state::Send<'d, B, K>,
    writes: &memory::Arena<'d, ID, B, K>,
    queue: Queue<'_, 'd, B, K, M>,
    queued: egress::Pending,
    physical: pool::raw::Physical<'d, ID>,
    target: ready::Target<'d>,
    token: &mut region::Token<region::Identity<'d>>,
) -> Result<memory::raw::DirectSlot<'d, B, K>, direct::Deferred>
where
    W: wire::Spec + 'w + 'd,
    B: data::raw::Payload<'d>,
    K: Copy,
    M: exec::Mode,
{
    let sending = source.send_status();
    if !matches!(
        writer::flow::unheld(&sending, send, queued).observe(&sending),
        writer::flow::Flow::Clear,
    ) {
        return Err(direct::Deferred::Busy);
    }
    let home = if let Some(home) = send.home() {
        writes.cancel_header(physical, target);
        memory::raw::DirectSlot { home }
    } else {
        let memory::Supply::Shared(gate) = &writes.direct else {
            return Err(direct::Deferred::Absent);
        };
        let Some(member) = gate.member(physical) else {
            return Err(direct::Deferred::Absent);
        };
        writes.cancel_header(physical, target);
        match unsafe { gate.claim(member, target) } {
            memory::Claim::Acquired(lease) => memory::raw::DirectSlot {
                home: o3::depot::arena::pool::Entry::value_ptr(lease.entry),
            },
            memory::Claim::Waiting => return Err(direct::Deferred::Capacity),
        }
    };
    queue.cancel_wait(token);
    Ok(home)
}

pub enum Error {
    Deferred(write::Deferred),
    Closed,
    Unavailable(exact::Failure),
    Rejected(write::Reject),
}

// This private function is called only while the public owning operation
// retains the exact Occupied<NonEmpty<S,G>> from which geometry is read.
pub(super) fn reserve_body<'work, 'schedule, 'w, 'd: 'work + 'schedule + 'w, ID: Identity, W, B, K, M, S, G>(
    source: &mut types::Control<'w, 'd, ID, W>,
    send: &writer::state::Send<'d, B, K>,
    schedule: Option<&'schedule mut deadline::Schedule<'d, ID>>,
    writes: &memory::Arena<'d, ID, B, K>,
    queue: Queue<'_, 'd, B, K, M>,
    value: &egress::NonEmpty<S, G>,
    budget: app::Work<'work, 'd>,
    driver: &mut driver::Context<'_, 'd>,
) -> Result<(
    app::Lease<'work, 'd>,
    Either<memory::raw::DirectSlot<'d, B, K>, Index<'d>>,
    dope_net::link::egress::Geometry,
    clock::Moment<'d>,
    &'schedule mut deadline::Schedule<'d, ID>,
), Error>
where
    W: wire::Spec + 'w + 'd,
    B: data::raw::Payload<'d>,
    K: Copy,
    M: exec::Mode,
    G: bound::Bound,
{
    let Some(work) = budget.lease() else {
        source.io().wake_target().wake();
        return Err(Error::Deferred(write::Deferred::Turn));
    };
    let now = driver.driver_ref().clock().now();
    if source.send_status().is_closed() {
        return Err(Error::Closed);
    }
    let Some(schedule) = schedule else {
        return Err(Error::Closed);
    };
    let target = source.io().wake_target();
    let physical = pool::raw::Physical::bind(source.key());
    let queued = queue.pending();
    let direct = match claim_direct::<ID, W, B, K, M>(
        source, send, writes, queue, queued, physical, target, driver.region_token(),
    ) {
        Ok(home) => return Ok((work, Either::Left(home), value.geometry(), now, schedule)),
        Err(cause) => cause,
    };
    let geometry = value.geometry();
    let amount = credit::Amount::new(dope_net::link::egress::Entries::new(1), geometry.resident());
    if !queue.fits(amount) {
        let cause = match direct {
            direct::Deferred::Absent => {
                writes.cancel_header(physical, target);
                None
            }
            direct::Deferred::Busy => writes.cancel_wait(physical, target)
                .then_some(write::Deferred::OrderedDrain),
            direct::Deferred::Capacity => Some(write::Deferred::Capacity),
        };
        queue.cancel_wait(driver.region_token());
        return match cause {
            Some(cause) => {
                schedule.ensure_send(source, now);
                Err(Error::Deferred(cause))
            }
            None => Err(Error::Rejected(write::Reject::Geometry(
                reserve::error::Full::Reserve(exact::Failure::Lane {
                    lane: queue.lane, geometry,
                }),
            ))),
        };
    }
    writes.cancel_wait(physical, target);
    let token = driver.region_token();
    match queue.pool.credit.mode.poll(
        token, queue, credit::Queued::one(geometry.resident()), target,
    ) {
        task::Poll::Pending => {
            schedule.ensure_send(source, now);
            return Err(Error::Deferred(write::Deferred::Capacity));
        }
        task::Poll::Ready(Err(cause)) => {
            return Err(Error::Unavailable(exact::Failure::Tickets {
                lane: queue.lane, cause,
            }));
        }
        task::Poll::Ready(Ok(())) => {}
    }
    match queue.pool.store.take_one(token) {
        Some(index) => Ok((work, Either::Right(index), geometry, now, schedule)),
        None => {
            queue.refund(token, amount);
            Err(Error::Unavailable(exact::Failure::Storage {
                lane: queue.lane, geometry,
            }))
        }
    }
}

// Private owning leaf. The sole consumer just initialized this exact reservation
// using the unchanged NonEmpty source used by reserve_body.
pub(super) unsafe fn publish_body<'work, 'w, 'd: 'work + 'w, ID: Identity, W, B, K, M>(
    source: &mut types::Control<'w, 'd, ID, W>,
    send: &mut writer::state::Send<'d, B, K>,
    schedule: &mut deadline::Schedule<'d, ID>,
    slots: &flight::Slots<'d, ID>,
    pending: pending::Handle<'_, 'd, ID>,
    queue: Queue<'_, 'd, B, K, M>,
    reservation: Either<memory::raw::DirectSlot<'d, B, K>, Index<'d>>,
    geometry: dope_net::link::egress::Geometry,
    work: app::Lease<'work, 'd>,
    now: clock::Moment<'d>,
    driver: &mut driver::Context<'_, 'd>,
)
where
    W: wire::Spec + 'w + 'd,
    B: data::raw::Payload<'d>,
    K: Copy,
    M: exec::Mode,
{
    let progress = match reservation {
        Either::Left(home) => {
            let flight = unsafe { &mut *home.home.as_ref().get() };
            flight.position.write(B::Position::default());
            send.begin(memory::access::Direct {
                home, body: Some(geometry.wire()),
                progress: memory::access::Progress::new(geometry.wire()),
            });
            schedule.ensure_send(source, now);
            memory::access::advance_send(source, send, slots, pending, driver)
        }
        Either::Right(index) => {
            unsafe {
                queue.publish_initialized(
                    driver.region_token(), index, geometry, dope_net::link::egress::Resident::ZERO,
                );
            }
            transmit::outcome::Progress::Idle
        }
    };
    let _permit = work.commit();
    if !matches!(progress, transmit::outcome::Progress::Submitted) {
        pending.wake();
    }
}
