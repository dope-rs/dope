use dope_core::driver::{route, route::Identity};
use o3::base::cell::region;

use crate::{
    app::receive::ingress,
    network::{
        connection::{event, pool::recv::{arrival, delivery, input, storage::queue::Ops as _}},
        wire::{self, terminal},
    },
};

mod choice;
pub(crate) use choice::Choice;

pub(crate) type Reservation<'a, 'w, 'd, ID, W, M> = Result<
    delivery::Data<'a, 'w, 'd, ID, W, <M as input::Mode<W>>::Kind, input::Receipt<W, M>>,
    event::Disposition,
>;

pub(crate) fn observe<'loan, 'ctx, 'a, 'w, 'd: 'w, ID, P, A, K>(
    context: &mut P::Context<'ctx>,
    resident: &'loan mut ingress::Resident<'a, 'w, 'd, ID, P>,
    recv: &'loan mut ingress::Receive<'a, 'w, 'd, ID, P>,
    runtime: &'loan mut <P::Wire as wire::Spec>::Runtime<'w, 'd, ID>,
    arrival: A,
    token: &region::Token<region::Identity<'d>>,
) -> Reservation<'loan, 'w, 'd, ID, P::Wire, P::Input>
where
    ID: Identity + 'd,
    P: ingress::Policy<'w, 'd, ID> + 'ctx,
    K: route::Selection,
    A: arrival::Arrival<'d, input::Receipt<P::Wire, P::Input>, Observed = event::Data<'d, (), K>>,
{
    let item = arrival.observe();
    let event = item.value.erase_route();
    let target = event.token();
    let connection = &mut **resident.get_mut();
    let source = &mut connection.control;
    let close = source.is_recv_done();
    let timing = item.phase.into();
    let (arm, fresh) = match &timing {
        arrival::Timing::Fresh(more) => {
            let Some(seen) = source.engine.operations.observe_recv(target, *more, close) else {
                return Err(event::Disposition::Drop);
            };
            let arm = if seen.is_probe() {
                source.engine.settle_probe().map_err(event::Disposition::Stale)?;
                source.engine.operations.recv.is_armable(close)
            } else {
                seen.rearm().is_needed()
            };
            (arm, true)
        }
        arrival::Timing::Replay(_) => (source.engine.operations.recv.is_armable(close), false),
    };
    if close {
        return if source.is_closing() && !source.engine.operations.recv.is_armed() {
            Err(event::Disposition::Parked(event::ParkRecv::Closing))
        } else {
            Err(event::Disposition::Drop)
        };
    }
    let cancel = source.engine.operations.recv.has_cancel();
    let paused = source.engine.operations.recv.is_paused();
    let receipt = match timing {
        arrival::Timing::Fresh(_) => P::receipt(context, recv.rearm.key(), &connection.state, token),
        arrival::Timing::Replay(receipt) => receipt,
    };
    let event = event.with_receipt(receipt);
    if let std::ops::ControlFlow::Break(place) = recv.storage.park::<false>(paused, fresh) {
        return Err(event::Disposition::Parked(match place {
            Ok(vacant) => {
                vacant.append(event::Kind::Data(event));
                if cancel {
                    recv.rearm.queue();
                }
                event::ParkRecv::Deferred
            }
            Err(cause) => {
                drop(event);
                event::ParkRecv::Failed(cause)
            }
        }));
    }
    let end = match source.engine.both(&mut source.terminal) {
        terminal::Admission::Open(end) => end,
        terminal::Admission::Closed => {
            drop(event);
            return Err(event::Disposition::Control(delivery::discarded(
                recv.rearm.reborrow(), arm, false,
            )));
        }
    };
    let send = if source.engine.operations.sending.is_inflight() {
        None
    } else {
        Some(&mut source.send)
    };
    <<P::Input as input::Mode<P::Wire>>::Ingress as Choice<P::Wire>>::reserve::<ID, P::Input>(
        runtime, &mut recv.storage, &mut recv.rearm,
        &mut source.engine, end, &mut source.wire, send, event, arm,
    )
}
