use crate::network::conn::setup::Native;
use crate::network::{
    conn::{
        egress::{
            self, Reject, credit, exec,
            reserve::{self, error::Full},
        },
        slot::transmit::direct,
    },
    listener::{
        self, Queue,
        conn::{
            NativeEgress,
            deadline::Kind,
            write::{self, Deferred, error::Admission},
        },
        writer::{flow, timers},
    },
    wire,
};
use dope_core::driver::{self, route::Identity};
use dope_net::link::egress::data;
use o3::buffer::resident::bound;
use std::{mem::MaybeUninit, task};

pub(super) fn select<'a, 'w, 'd: 'a + 'w, ID, W, B, K, M, N, Q, G, const LAZY: bool>(
    native: &mut NativeEgress<'_, 'w, 'd, ID, W, B, K, N>,
    arena: &'a listener::raw::Arena<'d, ID, B, K, N>,
    queue: Queue<'_, 'd, B, K, M>,
    schedule: &mut timers::Schedule<'d, ID>,
    driver: &mut driver::Local<'d>,
    output: &mut MaybeUninit<write::raw::Placement<'a, 'd, B, K, N, Q, G>>,
) -> Result<(), Admission>
where
    ID: Identity,
    W: wire::Spec + 'w + 'd,
    B: data::raw::Payload<'d>,
    K: Copy,
    M: exec::Mode,
    N: Native<'d>,
    Q: reserve::Geometry + for<'mode> TryFrom<&'mode listener::Reserve<M>>,
    G: bound::Bound,
{
    use write::raw::{Place, Storage};

    let source = direct::Open::try_new(native.source).ok_or(Admission::Closed)?;
    let queued = queue.pending();
    let send = &mut native.state.send;
    let selected = if LAZY {
        arena
            .select::<W, M, 1>(&source, queued, send)
            .map(|[grant]| grant)
    } else {
        arena
            .select::<W, M, 0>(&source, queued, send)
            .map(|[]| None)
    };
    let (direct, physical, target) = match selected {
        Ok(grant) => {
            output.write(match grant {
                Some(full) => Place::full(full),
                None => Place::bound(Storage::Direct),
            });
            return Ok(());
        }
        Err(rejected) => rejected,
    };
    let lane = credit::Lane::new(queue);
    let prepared = if let bound::Limit::AtMost(_, proof) = G::LIMIT
        && let Ok(bounds) = Q::try_from(&queue.pool.mode)
        && let Some(headers) = arena.headers_for::<M>()
        && let Some(header) = headers.member(physical)
    {
        Some((headers, header, proof, bounds))
    } else {
        None
    };
    let Some((headers, header, proof, bounds)) = prepared else {
        let Some(cause) =
            arena.unqueued::<M>(direct, physical, target, lane, driver.region_token())
        else {
            return Err(Admission::Rejected(Reject::Header));
        };
        schedule.ensure_send(native.source, driver.driver_ref());
        return Err(Admission::Deferred(cause));
    };
    let _ = arena.cancel_body(physical, target);
    let Some(header) = header.claim(target) else {
        lane.cancel(driver.region_token());
        schedule.ensure_send(native.source, driver.driver_ref());
        return Err(Admission::Deferred(Deferred::Capacity));
    };
    let reserved = match queue.poll_reserve(driver.region_token(), bounds, target) {
        task::Poll::Ready(Ok(slots)) => slots,
        task::Poll::Ready(Err(cause)) => {
            unsafe { headers.recycle(header) };
            if matches!(cause, Full::Lane(_)) {
                lane.cancel(driver.region_token());
            }
            cancel_idle(native, schedule, queued);
            return Err(Admission::Rejected(Reject::Geometry(cause)));
        }
        task::Poll::Pending => {
            unsafe { headers.recycle(header) };
            schedule.ensure_send(native.source, driver.driver_ref());
            return Err(Admission::Deferred(Deferred::Capacity));
        }
    };
    let slots = G::store(
        proof,
        (
            listener::raw::Lease {
                entry: header.into_raw(),
            },
            reserved,
            queued,
        ),
    );
    output.write(Place::bound(Storage::Queued(slots)));
    Ok(())
}

pub(super) fn cancel_idle<'w, 'd: 'w, ID, W, B, K, N>(
    native: &mut NativeEgress<'_, 'w, 'd, ID, W, B, K, N>,
    schedule: &mut timers::Schedule<'d, ID>,
    pending: egress::Pending,
) where
    ID: Identity,
    W: wire::Spec + 'w + 'd,
    B: data::raw::Payload<'d>,
    K: Copy,
    N: Native<'d>,
{
    if matches!(
        flow::current(&native.source.send_status(), &native.state.send, pending),
        flow::Flow::Clear
    ) {
        schedule.cancel(native.source, Kind::Send);
    }
}
