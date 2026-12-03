use crate::client::close::Request as _;
use crate::network::wire::receive::reserve::Kind as _;

use crate::{
    app::{env, receive},
    client::{
        self, app, attempt,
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
        connection::{
            egress::{self, reserve::demand},
            event,
            pool::{
                pending,
                recv::{delivery, input, storage::queue::Ops as _},
            },
        },
        wire::{
            self,
            receive::{publication::Policy as _, reserve},
            terminal,
        },
    },
    service::bindings::failures,
};
use dope_core::{
    driver::{self, retained::flight, route::Identity, schedule},
    io::recv::Lease,
};
use o3::mem::slot;
use std::ops::ControlFlow;
use wire::receive::Policy as _;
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
    target: schedule::ready::Target<'d>,
    mut resident: engine::Resident<'a, 'w, 'd, ID, N, E::Wire>,
    mut recv: engine::Receive<'a, 'w, 'd, ID, N, E::Wire>,
    mut bytes: slot::Occupied<'bytes, Lease<'d>>,
    receipt: wire::receive::publication::Receipt<E::Wire, N::Receipt>,
    mut arm: bool,
    flights: &flight::Slots<'d, ID>,
    egress: &mut egress::Storage<
        'd,
        ID,
        N::Send,
        (),
        { client::IOV_CAP },
        demand::Fallible,
        Option<egress::flight::Lease<'d, { client::IOV_CAP }>>,
    >,
    runtime: &mut <E::Wire as wire::Spec>::Runtime<'w, 'd, ID>,
    pending: &pending::Queue<'d, ID>,
    turn: schedule::Turn<'_, 'd>,
    driver: &mut driver::life::Lifecycle<'d, impl dope_core::io::Report>,
) where
    ID: Identity + 'd,
    E: env::Spec,
    E::Wire: wire::Spec + 'd,
    N: app::Application<'w, 'd, E::Wire, ID>,
    N::Continuation: app::resume::Mode<'w, 'd, E::Wire, N, ID>,
    <<E::Wire as wire::Spec>::Receive as wire::receive::Policy<E::Wire>>::Credit:
        delivery::Ownership<E::Wire, input::Ingress<E::Wire, crate::app::receive::Owned>>,
    N::Requests: send::Policy<'w, 'd, E::Wire, ID, N>,
    N::Failure: fail::Fail<'w, 'd, E::Wire, ID, N, S, E::Transport>,
    S: attempt::Control<'d, E::Transport, ID>,
    S::Error: attempt::Report<'w, 'd, E::Wire, ID, N, S::Receipt>,
    S::Mode: close::Finalize<'w, 'd, E::Wire, ID, N, S, E::Transport>,
    X: Mode<'d, ID> + liveness::Schedule<'d, ID, <E::Transport as dope_net::Transport>::Prepared>,
    F: failures::Source<N>,
    F::Sink: failures::end::Sink<'w, 'd, E::Wire, ID>,
{
    let key = recv.rearm.key();
    let paused = resident.get().control.engine.operations.recv.is_paused();
    let cancel = resident.get().control.engine.operations.recv.has_cancel();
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
            let admission = if control.engine.operations.lifecycle.close.is_discarded() {
                terminal::Admission::Closed
            } else {
                control
                    .terminal
                    .both(&mut control.engine.operations.recv, ready, &mut arm)
            };
            let end = match admission {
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
            let send = if control.engine.operations.sending.is_inflight() {
                None
            } else {
                Some(&mut control.send)
            };
            let input = 'reserve: {
                match wire::receive::Reserve::<E::Wire>::reserve::<ID>(
                    &mut control.wire,
                    send,
                    runtime,
                ) {
                    reserve::Outcome::Ready(transaction) => {
                        break 'reserve ({
                            let (remaining, finished) =
                                <<E::Wire as wire::Spec>::Receive as wire::receive::Policy<
                                    E::Wire,
                                >>::Discard::consume(
                                    &mut control.engine.discard, bytes.get_mut()
                                );
                            if remaining.is_zero() {
                                drop(bytes);
                                drop(transaction);
                                drop(end);
                                Err(event::ControlRecv::Discarded { finished })
                            } else {
                                match <<<E::Wire as wire::Spec>::Receive as wire::receive::Policy<
                                    E::Wire,
                                >>::Credit as delivery::Ownership<E::Wire, input::Ingress<E::Wire, crate::app::receive::Owned>>>::arm::<ID>(
                                    <input::Ingress<E::Wire, crate::app::receive::Owned> as crate::network::connection::pool::recv::storage::raw::Mode>::binding::<ID, wire::receive::publication::Receipt<E::Wire, N::Receipt>>(
                                        &recv.storage,
                                    ),
                                    key.target().dispatch(),
                                    ready.target(),
                                ) {
                                    Ok(credit) => {
                                        let item = <E::Wire as wire::Spec>::Receive::read_lease::<ID>(
                                            transaction,
                                            bytes.into_inner(),
                                            end,
                                        );
                                        <<<E::Wire as wire::Spec>::Receive as wire::receive::Policy<E::Wire>>::Credit
                            as delivery::Ownership<E::Wire, input::Ingress<E::Wire, crate::app::receive::Owned>>>::finish::<ID>(
                            credit, item, &mut control.engine.operations.recv, &mut arm,
                        )
                                    }
                                    Err(cause) => {
                                        drop(bytes);
                                        drop(transaction);
                                        drop(end);
                                        Err(event::ControlRecv::Credit(cause))
                                    }
                                }
                            }
                        });
                    }
                    reserve::Outcome::Blocked(block) => {
                        drop(end);
                        let parked = wire::receive::Reserve::<E::Wire>::wait::<
                            ID,
                            wire::receive::publication::Receipt<E::Wire, N::Receipt>,
                            <crate::app::receive::Owned as input::Mode<E::Wire>>::Storage,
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
                    let connection = &mut **resident.get_mut();
                    connection
                        .state
                        .record_recv(driver.driver_ref().clock().now());
                    if matches!(
                        connection.state.closing.state.get(),
                        Some(packed) if matches!(
                            packed.phase, conn::ClosePhase::Finalized | conn::ClosePhase::Claimed,
                        ),
                    ) {
                        drop(input);
                        drop(receipt);
                        break 'receive Ok(receive::Outcome::CloseAfter);
                    }
                    let id = conn::Id::from_key(key);
                    let ready = connection.control.io().wake_target();
                    let Some(active) = &mut connection.state.phase else {
                        drop(input);
                        drop(receipt);
                        break 'receive Ok(receive::Outcome::CloseAfter);
                    };
                    let receipt = <<E::Wire as wire::Spec>::Receive as wire::receive::Policy<
                        E::Wire,
                    >>::Publication::publish::<E::Wire, ID, N>(
                        receipt,
                        &state.app,
                        id,
                        &active.conn.conn_state,
                        driver.context().region_token(),
                    );
                    let result =
                        <N::Continuation as app::resume::Mode<'w, 'd, E::Wire, N, ID>>::receive(
                            &mut state.app,
                            &state.ingress,
                            &mut active.conn,
                            &mut connection.control,
                            &mut connection.state.closing,
                            &mut connection.state.work,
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
                        Ok(()) if connection.state.closing.is_closing() => {
                            receive::Outcome::CloseAfter
                        }
                        Ok(()) => receive::Outcome::Continue,
                    };
                    let urgency =
                        super::take_urgency(&mut connection.control, &mut connection.state.closing);
                    let Some(pair) = super::after_app(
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
    finish(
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
    target: schedule::ready::Target<'d>,
    mut resident: engine::Resident<'a, 'w, 'd, ID, N, E::Wire>,
    mut recv: engine::Receive<'a, 'w, 'd, ID, N, E::Wire>,
    value: slot::Occupied<
        'event,
        dope_core::io::event::net::recv::Completion<'d, dope_core::driver::route::Route, T>,
    >,
    flights: &flight::Slots<'d, ID>,
    egress: &mut egress::Storage<
        'd,
        ID,
        N::Send,
        (),
        { client::IOV_CAP },
        demand::Fallible,
        Option<egress::flight::Lease<'d, { client::IOV_CAP }>>,
    >,
    runtime: &mut <E::Wire as wire::Spec>::Runtime<'w, 'd, ID>,
    pending: &pending::Queue<'d, ID>,
    turn: schedule::Turn<'_, 'd>,
    driver: &mut driver::life::Lifecycle<'d, impl dope_core::io::Report>,
) where
    ID: Identity + 'd,
    E: env::Spec,
    E::Wire: wire::Spec + 'd,
    N: app::Application<'w, 'd, E::Wire, ID>,
    N::Continuation: app::resume::Mode<'w, 'd, E::Wire, N, ID>,
    N::Requests: send::Policy<'w, 'd, E::Wire, ID, N>,
    N::Failure: fail::Fail<'w, 'd, E::Wire, ID, N, S, E::Transport>,
    S: attempt::Control<'d, E::Transport, ID>,
    S::Error: attempt::Report<'w, 'd, E::Wire, ID, N, S::Receipt>,
    S::Mode: close::Finalize<'w, 'd, E::Wire, ID, N, S, E::Transport>,
    X: Mode<'d, ID> + liveness::Schedule<'d, ID, <E::Transport as dope_net::Transport>::Prepared>,
    F: failures::Source<N>,
    F::Sink: failures::end::Sink<'w, 'd, E::Wire, ID>,
    T: crate::network::connection::pool::recv::receiver::observed::Control<'d, EOF>,
{
    use crate::network::connection::pool::recv::receiver::observed;
    let token = value.token();
    let flow = value.flow();
    let next = 'receive: {
        let control = &mut resident.get_mut().control;
        let (arm, end, paused, follows_queue) = match observed::observe::<FRESH, EOF, ID, E::Wire, T>(
            control,
            pending.bound(recv.rearm.key()),
            token,
            flow,
        ) {
            Ok(Some(admitted)) => admitted,
            Ok(None) => {
                if T::REPORT_STOP {
                    driver.received(token, flow, T::result(value.value()));
                }
                return;
            }
            Err(cause) => {
                driver.received(token, flow, T::result(value.value()));
                drop(value);
                break 'receive Err(cause);
            }
        };
        match recv.storage.park::<true>(paused, follows_queue) {
            ControlFlow::Continue(()) => {}
            ControlFlow::Break(place) => {
                let parked = match place {
                    Ok(vacant) => {
                        vacant.append(T::queued(value.into_inner()));
                        if control.engine.operations.recv.has_cancel() {
                            recv.rearm.queue();
                        }
                        event::ParkRecv::Deferred
                    }
                    Err(error) => {
                        driver.received(token, flow, T::result(value.value()));
                        drop(value);
                        event::ParkRecv::Failed(error)
                    }
                };
                break 'receive Err(event::Disposition::Parked(parked));
            }
        }
        let (_, _, payload) = value.into_inner().into_parts();
        match T::apply::<FRESH, ID, E::Wire>(
            payload,
            control,
            &mut recv.rearm,
            token,
            flow,
            arm,
            end,
            driver,
        ) {
            Ok(Some(next)) => Err(event::Disposition::Control(next)),
            Ok(None) => return,
            Err(cause) => Err(cause),
        }
    };
    finish(
        state, target, resident, recv, next, flights, egress, runtime, pending, turn, driver,
    );
}
