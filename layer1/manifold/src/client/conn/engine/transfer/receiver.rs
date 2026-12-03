use crate::client::close::Request as _;
use crate::network::wire::receive::reserve::Kind as _;
use dope_core::dope_sys::io::reactor::event::{Entry, Item, Report, kind};
use dope_core::driver::retained::flight;

use crate::{
    app::{
        env,
        receive::{self, Owned},
    },
    client::{
        self,
        app::{self, resume},
        attempt,
        conn::{
            self,
            engine::{
                self,
                drive::policy::finish,
                liveness,
                ops::{close, fail},
                transfer::send,
            },
        },
        side::mode::Mode,
    },
    network::{
        conn::{
            egress::{self, flight::Lease, reserve::demand},
            event,
            pool::{
                pending,
                recv::{
                    controls, delivery, input,
                    storage::{self, queue::Ops as _},
                },
            },
        },
        wire::{
            self,
            receive::{
                Policy, Reserve,
                publication::{self, Policy as _},
                reserve,
            },
            terminal,
        },
    },
    service::bindings::failures::{self, end},
};
use dope_core::driver::{
    life,
    retained::flight::Complete,
    route::Identity,
    schedule::{self, ready},
};
use o3::mem::slot;
use std::ops::ControlFlow;
use wire::receive::discard::Policy as _;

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
    mut bytes: slot::Occupied<'bytes, crate::Received<'d>>,
    receipt: publication::Receipt<E::Wire, N::Receipt>,
    mut arm: bool,
    flights: &flight::raw::Slots<'d, ID>,
    egress: &mut egress::Storage<
        'd,
        ID,
        N::Send,
        (),
        { client::IOV_CAP },
        demand::Fallible,
        Option<Lease<'d, { client::IOV_CAP }>>,
    >,
    runtime: &mut <E::Wire as wire::Spec>::Runtime<'w, 'd, ID>,
    pending: &pending::Queue<'d, ID>,
    turn: schedule::Turn<'_, 'd>,
    driver: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
) where
    ID: Identity + 'd,
    E: env::Spec,
    E::Wire: wire::Spec + 'd,
    N: app::Application<'w, 'd, E::Wire, ID>,
    N::Continuation: resume::Mode<'w, 'd, E::Wire, N, ID>,
    <<E::Wire as wire::Spec>::Receive as Policy<E::Wire>>::Credit:
        delivery::Ownership<E::Wire, input::Ingress<E::Wire, Owned>>,
    N::Requests: send::Policy<'w, 'd, E::Wire, ID, N>,
    N::Failure: fail::Fail<'w, 'd, E::Wire, ID, N, S, E::Transport>,
    S: attempt::Control<'d, E::Transport, ID>,
    S::Error: attempt::Report<'w, 'd, E::Wire, ID, N, S::Receipt>,
    S::Mode: close::Finalize<'w, 'd, E::Wire, ID, N, S, E::Transport>,
    X: Mode<'d, ID> + liveness::Schedule<'d, ID, <E::Transport as dope_net::Transport>::Prepared>,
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
            let ready = control.engine.establish.ready_handle();
            let admit = if control.engine.lifecycle.close.is_discarded() {
                terminal::Admission::Closed
            } else {
                control
                    .terminal
                    .both(&mut control.engine.recv, ready, &mut arm)
            };
            let end = match admit {
                terminal::Admission::Open(end) => end,
                terminal::Admission::Closed => {
                    drop(bytes);
                    drop(receipt);
                    if arm {
                        recv.rearm.queue();
                    }
                    break 'receive Err(event::Disposition::Control(
                        event::ControlRecv::Discarded { finished: false },
                    ));
                }
            };
            let send = if control.engine.active.get().is_some() {
                None
            } else {
                Some(&mut control.send)
            };
            let input = 'reserve: {
                match Reserve::<E::Wire>::reserve::<ID>(&mut control.wire, send, runtime) {
                    reserve::Outcome::Ready(txn) => {
                        break 'reserve ({
                            let (rest, finished) = <<E::Wire as wire::Spec>::Receive as Policy<
                                E::Wire,
                            >>::Discard::consume(
                                &mut control.engine.discard, bytes.get_mut()
                            );
                            if rest.is_zero() {
                                drop(bytes);
                                drop(txn);
                                drop(end);
                                Err(event::ControlRecv::Discarded { finished })
                            } else {
                                match <<<E::Wire as wire::Spec>::Receive as Policy<
                                    E::Wire,
                                >>::Credit as delivery::Ownership<E::Wire, input::Ingress<E::Wire, Owned>>>::arm::<ID>(
                                    <input::Ingress<E::Wire, Owned> as storage::raw::Mode>::binding::<ID, publication::Receipt<E::Wire, N::Receipt>>(
                                        &recv.storage,
                                    ),
                                    key.target().dispatch(),
                                    ready.target(),
                                ) {
                                    Ok(credit) => {
                                        let item = <<E::Wire as wire::Spec>::Receive as Policy<E::Wire>>::read_lease::<ID>(
                                            txn,
                                            bytes.into_inner(),
                                            end,
                                        );
                                        <<<E::Wire as wire::Spec>::Receive as Policy<E::Wire>>::Credit
                            as delivery::Ownership<E::Wire, input::Ingress<E::Wire, Owned>>>::finish::<ID>(
                            credit, item, &mut control.engine.recv, &mut arm,
                        )
                                    }
                                    Err(cause) => {
                                        drop(bytes);
                                        drop(txn);
                                        drop(end);
                                        Err(event::ControlRecv::Credit(cause))
                                    }
                                }
                            }
                        });
                    }
                    reserve::Outcome::Blocked(block) => {
                        drop(end);
                        let parked = Reserve::<E::Wire>::wait::<
                            ID,
                            publication::Receipt<E::Wire, N::Receipt>,
                            <Owned as input::Mode<E::Wire>>::Storage,
                        >(
                            block,
                            &mut recv.storage,
                            &mut recv.rearm,
                            &mut control.engine,
                            event::Data::new(bytes.into_inner(), receipt),
                        );
                        break 'receive Err(event::Disposition::Parked(parked));
                    }
                    reserve::Outcome::Failed(error) => {
                        end.terminal(terminal::Terminal::Failed(error.into()));
                        drop(bytes);
                        drop(receipt);
                        if arm {
                            recv.rearm.queue();
                        }
                        break 'receive Err(event::Disposition::Control(
                            event::ControlRecv::NoChunk,
                        ));
                    }
                }
            };
            if arm {
                recv.rearm.queue();
            }
            break 'receive match input {
                Err(control) => {
                    drop(receipt);
                    Err(event::Disposition::Control(control))
                }
                Ok(input) => {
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
                        <<E::Wire as wire::Spec>::Receive as Policy<E::Wire>>::Publication::publish::<
                            E::Wire,
                            ID,
                            N,
                        >(
                            receipt,
                            &state.app,
                            id,
                            &active.conn.conn_state,
                            driver.context().region_token(),
                        );
                    let result = <N::Continuation as resume::Mode<'w, 'd, E::Wire, N, ID>>::receive(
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
                    let urgency = engine::take_urgency(&mut conn.control, &mut conn.state.closing);
                    let Some(pair) = engine::after_app(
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
                    Ok(done)
                }
            };
        }
        Err(event::Disposition::Parked(parked))
    };
    let _ = finish(
        state, target, resident, recv, done, flights, egress, runtime, pending, turn, driver,
    );
}

pub(in crate::client::conn::engine) fn control<
    'event,
    'a,
    'w,
    'd: 'w,
    const FRESH: bool,
    const EOF: bool,
    ID,
    N,
    S,
    E,
    X,
    F,
    T,
>(
    state: &mut engine::State<'w, 'd, ID, N, S, E, X, F>,
    target: ready::Target<'d>,
    mut resident: engine::Resident<'a, 'w, 'd, ID, N, E::Wire>,
    mut recv: engine::Receive<'a, 'w, 'd, ID, N, E::Wire>,
    value: slot::Occupied<'event, Entry<Complete<'d>, kind::Recv, Item<T>>>,
    flights: &flight::raw::Slots<'d, ID>,
    egress: &mut egress::Storage<
        'd,
        ID,
        N::Send,
        (),
        { client::IOV_CAP },
        demand::Fallible,
        Option<Lease<'d, { client::IOV_CAP }>>,
    >,
    runtime: &mut <E::Wire as wire::Spec>::Runtime<'w, 'd, ID>,
    pending: &pending::Queue<'d, ID>,
    turn: schedule::Turn<'_, 'd>,
    driver: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
) where
    ID: Identity + 'd,
    E: env::Spec,
    E::Wire: wire::Spec + 'd,
    N: app::Application<'w, 'd, E::Wire, ID>,
    N::Continuation: resume::Mode<'w, 'd, E::Wire, N, ID>,
    N::Requests: send::Policy<'w, 'd, E::Wire, ID, N>,
    N::Failure: fail::Fail<'w, 'd, E::Wire, ID, N, S, E::Transport>,
    S: attempt::Control<'d, E::Transport, ID>,
    S::Error: attempt::Report<'w, 'd, E::Wire, ID, N, S::Receipt>,
    S::Mode: close::Finalize<'w, 'd, E::Wire, ID, N, S, E::Transport>,
    X: Mode<'d, ID> + liveness::Schedule<'d, ID, <E::Transport as dope_net::Transport>::Prepared>,
    F: failures::Source<N>,
    F::Sink: end::Sink<'w, 'd, E::Wire, ID>,
    T: controls::Control<'d, EOF>,
{
    let Some(next) = controls::control::<FRESH, EOF, ID, E::Wire, Owned, _, T>(
        &mut resident.get_mut().control,
        &mut recv,
        pending,
        value,
        driver,
    ) else {
        return;
    };
    let _ = finish(
        state,
        target,
        resident,
        recv,
        Err(next),
        flights,
        egress,
        runtime,
        pending,
        turn,
        driver,
    );
}
