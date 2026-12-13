use crate::network::conn::setup::Native;
use crate::network::{
    conn::{
        egress::{
            self, Reject,
            reserve::{self, error::Full},
        },
        slot::{transmit::direct, types::Access as _},
    },
    listener::{
        self,
        conn::{
            Ctx, Spec,
            deadline::Kind,
            write::{self, Context, Deferred, error::Admission},
        },
        writer::{flow, state, timers::Schedule},
    },
};
use dope_core::driver;
use o3::{
    base::{Either, cell::region},
    buffer::resident::bound,
    depot::arena::pool::recycle,
    mem::{self, slot},
};
use std::task;

pub(super) fn prepare<'out, 'turn, 'a, 'w, 'd, X, G, Q, const LAZY: bool>(
    context: &'a mut Ctx<'turn, 'w, 'd, X>,
    driver: &'a mut driver::Local<'d>,
    output: slot::Vacant<'out, write::Turn<'turn, 'a, 'w, 'd, X, G, LAZY, Q>>,
) -> Result<slot::Occupied<'out, write::Turn<'turn, 'a, 'w, 'd, X, G, LAZY, Q>>, Admission>
where
    X: Spec<'d>,
    Q: reserve::Geometry + for<'mode> TryFrom<&'mode listener::Reserve<X::Mode>>,
    G: bound::Bound,
{
    use crate::network::listener::conn::write::sealed::{Place, Turn, turn::Claim};

    let Some(work) = context.work.lease() else {
        context.egress.native.source.0.wake_target().wake();
        return Err(Admission::Deferred(Deferred::Turn));
    };
    let schedule = context.schedule.as_deref_mut().ok_or(Admission::Closed)?;
    let (mut context, homes) = Context::split(&mut context.egress, schedule, driver);
    let arena = &mut *context.writes;
    let queue = *context.queue;
    let driver = &mut *context.driver;
    let claim = 'reserve: {
        let source = direct::Open::try_new(context.source).ok_or(Admission::Closed)?;
        let queued = queue.pending();
        let flow = flow::classify(&source.status(), context.state, queued);
        let selected = arena.select::<X::Wire, X::Mode>(&source, flow, homes, driver.state_token());
        let (direct, physical, target) = match selected {
            Ok(mut slot) => {
                let selected = slot.home.get_mut();
                if !LAZY {
                    recycle::Ticket::bind_mut(selected, &mut arena.direct)
                        .0
                        .0
                        .truncate(0);
                } else if let Either::Right(bound) = selected {
                    bound.pin(&mut arena.direct).0.truncate(0);
                }
                break 'reserve Place::Direct(slot);
            }
            Err(rejected) => rejected,
        };
        let lane = queue.row.account();
        let prepared = if let bound::Limit::AtMost(_, proof) = G::LIMIT
            && let Ok(bounds) = Q::try_from(queue.row.context())
            && let Some((waiting, stock)) = arena.headers_for::<X::Mode>()
        {
            Some((waiting, stock, proof, bounds))
        } else {
            None
        };
        let Some((waiting, stock, proof, bounds)) = prepared else {
            let Some(cause) =
                arena.unqueued::<X::Mode>(direct, physical, target, lane, driver.regions_mut())
            else {
                return Err(Admission::Rejected(Reject::Header));
            };
            context
                .schedule
                .ensure_send(context.source, driver.driver_ref());
            return Err(Admission::Deferred(cause));
        };
        let _ = arena.cancel_body(physical, target, driver.state_token());
        let Some(header) = waiting.claim(physical, target, driver.state_token(), stock) else {
            lane.cancel(driver.region_token());
            context
                .schedule
                .ensure_send(context.source, driver.driver_ref());
            return Err(Admission::Deferred(Deferred::Capacity));
        };
        let reserved = match bounds.poll(
            queue,
            region::Cells::from_token(driver.region_token()),
            target,
        ) {
            task::Poll::Ready(Ok(slots)) => slots,
            task::Poll::Ready(Err(cause)) => {
                waiting.release(header, driver.state_token(), stock);
                if matches!(cause, Full::Lane(_)) {
                    lane.cancel(driver.region_token());
                }
                cancel_idle(&mut context, queued);
                return Err(Admission::Rejected(Reject::Geometry(cause)));
            }
            task::Poll::Pending => {
                waiting.release(header, driver.state_token(), stock);
                context
                    .schedule
                    .ensure_send(context.source, driver.driver_ref());
                return Err(Admission::Deferred(Deferred::Capacity));
            }
        };
        Place::Queued(proof, arena.headers.stage(header), reserved, queued)
    };
    let claim = Claim {
        context,
        reservation: claim,
    };
    Ok(output.insert(Turn {
        claim: mem::Lease::open(claim, work),
    }))
}

pub(super) fn cancel_idle<'d, X: Spec<'d>>(
    context: &mut Context<'_, '_, '_, 'd, X>,
    pending: egress::Pending,
) {
    cancel::<X>(context.source, context.state, context.schedule, pending);
}

pub(super) fn cancel<'d, X: Spec<'d>>(
    source: &crate::Control<'_, 'd, X::Id, X::Wire, X::Native>,
    state: &state::State<'d, X::Id, X::Body, X::Tag>,
    schedule: &mut Schedule<'d, X::Id>,
    pending: egress::Pending,
) {
    if matches!(
        flow::classify(&source.send_status(), state, pending),
        flow::Flow::Clear
    ) {
        schedule.cancel(source, Kind::Send);
    }
}
