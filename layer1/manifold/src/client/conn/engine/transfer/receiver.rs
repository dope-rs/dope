use crate::client::session::Observation as _;
use crate::client::close::Request as _;
use crate::client::conn::engine::ops::close::gate;
use dope_core::dope_sys::io::reactor::event::Report;
use dope_core::driver::retained::flight;

use crate::{
    app::{
        env,
        receive::{self, Owned},
    },
    client::{
        app::{self, resume::Mode},
        attempt,
        conn::{
            self, claim,
            engine::{
                self,
                drive::policy::finish,
                liveness,
                ops::{close, fail},
                transfer::send,
            },
        },
        side::mode,
    },
    network::{
        conn::{
            event,
            pool::{
                pending,
                recv::{delivery, storage::queue::Ops as _},
            },
        },
        wire::{
            self,
            receive::{Policy, publish::Policy as _},
        },
    },
    service::bindings::failures::{self, end},
};
use dope_core::driver::{
    life,
    route::Identity,
    schedule::{self, ready},
};
use o3::mem::slot;
use std::ops::ControlFlow;

pub(in crate::client::conn::engine) fn read<
    'bytes,
    'a,
    'w,
    'd: 'w,
    const FRESH: bool,
    ID,
    N,
    S,
    E,
    X,
    F,
>(
    state: &mut engine::State<'w, 'd, ID, N, S, E, X, F>,
    target: ready::Target<'d>,
    mut resident: engine::Resident<'a, 'w, 'd, ID, N, E::Wire>,
    mut recv: engine::Receive<'a, 'w, 'd, ID, N, E::Wire>,
    bytes: slot::Occupied<'bytes, crate::Received<'d>>,
    receipt: engine::Receipt<'w, 'd, ID, N, E::Wire>,
    arm: bool,
    flights: &flight::raw::Slots<'d, ID>,
    egress: &mut engine::Egress<'d, ID, N::Send>,
    runtime: &mut <E::Wire as wire::Spec>::Runtime<'w, 'd, ID>,
    pending: &pending::Queue<'d, ID>,
    turn: schedule::Turn<'_, 'd>,
    driver: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
) where
    ID: Identity + 'd,
    E: env::Spec,
    E::Wire: wire::Spec + 'd,
    N: app::Application<'w, 'd, E::Wire, ID>,
    <<E::Wire as wire::Spec>::Receive as Policy<E::Wire>>::Credit:
        delivery::Ownership<E::Wire, engine::RecvStore<E::Wire>>,
    N::Requests: send::Policy<'w, 'd, E::Wire, ID, N>,
    N::Failure: fail::Fail<'w, 'd, E::Wire, ID, N, S, E::Transport>,
    S: attempt::Control<'d, E::Transport, ID>,
    S::Error: attempt::Report<'w, 'd, E::Wire, ID, N, S::Receipt>,
    S::Mode: close::Finalize<'w, 'd, E::Wire, ID, N, S, E::Transport>,
    X: mode::Mode<'d, ID> + liveness::Schedule<'d, ID, <E::Transport as dope_net::Transport>::Prepared>,
    F: failures::Source<N>,
    F::Sink: end::Sink<'w, 'd, E::Wire, ID>,
{
    let key = recv.rearm.key();
    let paused = resident.get().control.engine.recv.is_paused();
    let cancel = resident.get().control.engine.recv.has_cancel();
    let done = 'receive: {
        let parked;
        if let ControlFlow::Break(place) = recv.storage.park::<false>(paused, FRESH) {
            parked = match place {
                Ok(vacant) => {
                    vacant.append(event::Completion::Data(event::Data::new(
                        bytes.into_inner(),
                        receipt,
                    )));
                    if cancel {
                        recv.rearm.queue();
                    }
                    event::ParkRecv::Deferred
                }
                Err(error) => {
                    drop(bytes);
                    drop(receipt);
                    event::ParkRecv::Failed(error)
                }
            };
        } else {
            let control = &mut resident.get_mut().control;
            let (input, receipt) = match delivery::read_native::<
                ID,
                E::Wire,
                Owned,
                <<E::Wire as wire::Spec>::Receive as Policy<E::Wire>>::Credit,
                _,
            >(
                control, &mut recv, bytes, receipt, arm, runtime
            ) {
                Ok(delivery) => delivery,
                Err(cause) => break 'receive Err(cause),
            };
            let (_, queue) = egress.lanes.bind_mut(key);
            let queued = recv.storage.has_queued();
            let conn = &mut **resident.get_mut();
            conn.state.record_recv(driver.driver_ref().clock().now());
            if matches!(
                conn.state.closing.state.get(),
                Some(packed) if matches!(
                    packed.phase, conn::ClosePhase::Finalized | conn::ClosePhase::Claimed,
                ),
            ) {
                drop(input);
                drop(receipt);
                break 'receive Ok(receive::Outcome::CloseAfter);
            }
            let id = conn::Id::from_key(key);
            let ready = conn.control.io().wake_target();
            let Some(active) = &mut conn.state.phase else {
                drop(input);
                drop(receipt);
                break 'receive Ok(receive::Outcome::CloseAfter);
            };
            let receipt =
                match <<E::Wire as wire::Spec>::Receive as Policy<E::Wire>>::Publication::OBSERVE {
                    Some(observe) => observe.publish(receipt),
                    None => {
                        drop(receipt);
                        <N::Continuation as Mode<'w, 'd, E::Wire, N, ID>>::Observation::receipt(
                            &state.app,
                            id,
                            &active.conn.conn_state,
                            driver.context().region_token(),
                        )
                    }
                };
            let result = <N::Continuation as Mode<'w, 'd, E::Wire, N, ID>>::receive(
                &mut state.app,
                &state.ingress,
                &mut active.conn,
                &mut conn.control,
                &mut conn.state.closing,
                &mut conn.state.work,
                &mut recv.rearm,
                pending.bound(key),
                queued,
                input,
                receipt,
                turn.reborrow().app(),
                id,
                ready,
                queue,
                driver.context(),
            );
            let done = match result {
                Err(error) => receive::Outcome::Failed(error),
                Ok(()) if conn.state.closing.is_closing() => receive::Outcome::CloseAfter,
                Ok(()) => receive::Outcome::Continue,
            };
            let urgency = gate::take_urgency(&mut conn.control, &mut conn.state.closing);
            let Some(pair) = after_app(
                state,
                target,
                resident,
                recv,
                urgency,
                &done,
                queued,
                flights,
                egress,
                runtime,
                pending,
                turn.reborrow(),
                driver,
            ) else {
                return;
            };
            (resident, recv) = pair;
            break 'receive Ok(done);
        }
        Err(event::Disposition::Parked(parked))
    };
    let _ = finish(
        state, target, resident, recv, done, flights, egress, runtime, pending, turn, driver,
    );
}

pub(in crate::client::conn::engine) fn after_app<'a, 'w, 'd: 'w, ID, N, S, E, X, F>(
    state: &mut engine::State<'w, 'd, ID, N, S, E, X, F>,
    target: ready::Target<'d>,
    mut resident: engine::Resident<'a, 'w, 'd, ID, N, E::Wire>,
    recv: engine::Receive<'a, 'w, 'd, ID, N, E::Wire>,
    urgency: claim::Urgency,
    outcome: &receive::Outcome,
    queued: bool,
    flights: &flight::raw::Slots<'d, ID>,
    egress: &mut engine::Egress<'d, ID, N::Send>,
    runtime: &mut <E::Wire as wire::Spec>::Runtime<'w, 'd, ID>,
    pending: &pending::Queue<'d, ID>,
    turn: schedule::Turn<'_, 'd>,
    driver: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
) -> Option<(
    engine::Resident<'a, 'w, 'd, ID, N, E::Wire>,
    engine::Receive<'a, 'w, 'd, ID, N, E::Wire>,
)>
where
    ID: Identity + 'd,
    E: env::Spec,
    E::Wire: wire::Spec + 'd,
    N: app::Application<'w, 'd, E::Wire, ID>,
    N::Requests: send::Policy<'w, 'd, E::Wire, ID, N>,
    N::Failure: fail::Fail<'w, 'd, E::Wire, ID, N, S, E::Transport>,
    S: attempt::Control<'d, E::Transport, ID>,
    S::Error: attempt::Report<'w, 'd, E::Wire, ID, N, S::Receipt>,
    S::Mode: close::Finalize<'w, 'd, E::Wire, ID, N, S, E::Transport>,
    X: mode::Mode<'d, ID> + liveness::Schedule<'d, ID, <E::Transport as dope_net::Transport>::Prepared>,
{
    if matches!(urgency, claim::Urgency::Deferred)
        && !matches!(outcome, receive::Outcome::Failed(_))
    {
        let key = recv.rearm.key();
        let (lane, queue) = egress.lanes.bind_mut(key);
        send::submit(
            state,
            resident.get_mut(),
            pending.bound(key),
            lane,
            queue,
            &egress.flights,
            flights,
            target,
            queued,
            turn.reborrow(),
            driver.context(),
        );
        if let Some(reason) = gate::ready(&state.app, &**resident.get(), driver.context()) {
            return close::close_entry::<true, _, _, _, _, _, _>(
                state, target, resident, recv, reason, flights, egress, runtime, pending, turn,
                driver,
            );
        }
    }
    Some((resident, recv))
}
