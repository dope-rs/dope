use crate::client::close::Request as _;
use crate::client::conn::engine::ops::close::{gate, sealed::close_entry};
use crate::client::session::Observation as _;
use dope_core::dope_sys::io::reactor::event::Report;

use crate::{
    app::{env, receive},
    client::{
        Destination,
        app::{self, resume::Mode},
        attempt,
        close::Reason,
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
                self,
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
use std::{mem::MaybeUninit, ops::ControlFlow};

type Delivery<'bytes, 'w, 'd, ID, N, W> = (
    slot::Occupied<'bytes, crate::Received<'d>>,
    engine::Receipt<'w, 'd, ID, N, W>,
    bool,
);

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
    (mut resident, mut recv): engine::Selected<'a, 'w, 'd, ID, N, E::Wire>,
    (bytes, receipt, arm): Delivery<'bytes, 'w, 'd, ID, N, E::Wire>,
    mut io: engine::Io<'_, 'w, 'd, ID, N::Send, E::Wire>,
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
    S: attempt::Retire<'d, E::Transport, ID>,
    S::Error: attempt::Report<'w, 'd, E::Wire, ID, N, S::Receipt>,
    S::Mode: close::Finalize<'w, 'd, E::Wire, ID, N, S, E::Transport>,
    X: mode::Mode<'d, ID>
        + liveness::Schedule<'d, ID, <E::Transport as dope_net::Transport>::Prepared>,
    F: failures::Source<N>,
    F::Sink: end::Sink<'w, 'd, E::Wire, ID>,
{
    let key = recv.rearm.key();
    let flow = &resident.get().control.engine.recv;
    let paused = flow.is_paused();
    let cancel = flow.has_cancel();
    let done = 'receive: {
        if let ControlFlow::Break(place) = recv.storage.park::<false>(paused, FRESH) {
            let parked = match place {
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
            break 'receive Err(event::Disposition::Parked(parked));
        }
        let conn = &mut **resident.get_mut();
        let mut output = MaybeUninit::uninit();
        let (input, receipt) = match delivery::read_native::<
            ID,
            E::Wire,
            engine::Input,
            <N::Continuation as Mode<'w, 'd, E::Wire, N, ID>>::Bill,
            <<E::Wire as wire::Spec>::Receive as Policy<E::Wire>>::Credit,
            _,
        >(
            &mut conn.control,
            &mut recv,
            bytes,
            receipt,
            arm,
            io.runtime,
            slot::Vacant::new(&mut output),
        ) {
            Ok((input, receipt)) => (input.into_inner(), receipt),
            Err(cause) => break 'receive Err(cause),
        };
        conn.state.record_recv(driver.driver_ref().clock().now());
        let Some(active) = conn.state.phase.as_mut().filter(|_phase| {
            !matches!(
                conn.state.closing.state.get(),
                Some(packed) if matches!(
                    packed.phase, conn::ClosePhase::Finalized | conn::ClosePhase::Claimed,
                ),
            )
        }) else {
            drop(input);
            drop(receipt);
            break 'receive Ok(receive::Outcome::CloseAfter);
        };
        let queued = recv.storage.has_queued();
        let id = conn::Id::from_key(key);
        let ready = conn.control.io().wake_target();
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
        let result = <N::Continuation as Mode<'w, 'd, E::Wire, N, ID>>::receive::<FRESH>(
            (&mut state.app, &state.ingress, &mut active.conn),
            (
                &mut conn.control,
                &mut conn.state.closing,
                &mut conn.state.work,
                &mut recv.rearm,
                io.pending.bound(key),
                queued,
            ),
            input,
            receipt,
            turn.reborrow().app(),
            Destination {
                id,
                ready,
                pool: &io.egress.lanes.pool,
            },
            driver.context(),
        );
        let done = match result {
            Err(error) => receive::Outcome::Failed(error),
            Ok(()) if conn.state.closing.is_closing() => receive::Outcome::CloseAfter,
            Ok(()) => receive::Outcome::Continue,
        };
        let urgency = gate::take_urgency(&mut conn.control, &mut conn.state.closing);
        if let Some(reason) = after_app(
            state,
            target,
            (conn, key),
            (urgency, &done, queued),
            io.reborrow(),
            turn.reborrow(),
            driver,
        ) {
            let Some(pair) = close_entry::<true, _, _, _, _, _, _>(
                state,
                target,
                (resident, recv),
                reason,
                io.reborrow(),
                turn.reborrow(),
                driver,
            ) else {
                return;
            };
            (resident, recv) = pair;
        }
        Ok(done)
    };
    let _ = finish(state, target, (resident, recv), done, io, turn, driver);
}

pub(in crate::client::conn::engine) fn after_app<'w, 'd: 'w, ID, N, S, E, X, F>(
    state: &mut engine::State<'w, 'd, ID, N, S, E, X, F>,
    target: ready::Target<'d>,
    (conn, key): (&mut engine::Slot<'w, 'd, ID, N, E::Wire>, pool::Key<'d, ID>),
    (urgency, outcome, queued): (claim::Urgency, &receive::Outcome, bool),
    io: engine::Io<'_, 'w, 'd, ID, N::Send, E::Wire>,
    turn: schedule::Turn<'_, 'd>,
    driver: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
) -> Option<Reason>
where
    ID: Identity + 'd,
    E: env::Spec,
    E::Wire: wire::Spec + 'd,
    N: app::Application<'w, 'd, E::Wire, ID>,
    N::Requests: send::Policy<'w, 'd, E::Wire, ID, N>,
    N::Failure: fail::Fail<'w, 'd, E::Wire, ID, N, S, E::Transport>,
    S: attempt::Retire<'d, E::Transport, ID>,
    S::Error: attempt::Report<'w, 'd, E::Wire, ID, N, S::Receipt>,
    S::Mode: close::Finalize<'w, 'd, E::Wire, ID, N, S, E::Transport>,
    X: mode::Mode<'d, ID>
        + liveness::Schedule<'d, ID, <E::Transport as dope_net::Transport>::Prepared>,
{
    if matches!(urgency, claim::Urgency::Deferred)
        && !matches!(outcome, receive::Outcome::Failed(_))
    {
        let (lane, queue) = io.egress.lanes.bind_mut(key);
        let core = driver.context();
        send::submit(
            state,
            conn,
            (
                io.pending.bound(key),
                lane,
                queue,
                &io.egress.flights,
                io.flights,
            ),
            target,
            queued,
            turn.reborrow(),
            core,
        );
        return gate::ready(&state.app, conn, core);
    }
    None
}
