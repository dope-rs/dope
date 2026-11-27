use crate::{
    app::{
        env,
        receive::{self, ingress::Single},
    },
    client::{
        self, app, attempt,
        conn::{
            self, State, closing,
            engine::{
                self,
                drive::policy::finish,
                liveness,
                ops::{close, fail},
                transfer::{effect, send},
            },
            flow, state,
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
            receive::{batch, publication::Policy as _, reserve},
            terminal,
        },
    },
};
use dope_core::{
    driver::{
        self,
        retained::flight,
        route::Identity,
        schedule::{self, app::batch::Reserved},
    },
    io::recv::Lease,
};
use input::Dispatch as _;
use o3::mem::slot;
use send::Policy as _;
use std::{marker, ops::ControlFlow};
use wire::receive::Policy as _;
use wire::receive::discard::Policy as _;

pub(in crate::client::conn::engine) trait Read<'w, 'd: 'w, ID, A, S, E, X>
where
    ID: Identity + 'd,
    A: app::Application<'d, ID>,
    S: attempt::Control<'d, E::Transport, ID>,
    E: env::Spec<Wire = A::Wire>,
    X: Mode<'d, ID>,
{
    type Work<'turn>: crate::app::receive::ingress::Admission<'turn, 'd>
    where
        'd: 'turn;

    fn read<'bytes, 'turn, 'a, const FRESH: bool>(
        context: &mut engine::Context<'_, 'd, ID, A, S, E, X>,
        resident: engine::Resident<'a, 'w, 'd, ID, A>,
        recv: engine::Receive<'a, 'd, ID, A>,
        bytes: slot::Occupied<'bytes, Lease<'d>>,
        receipt: input::Receipt<A::Wire, A::Input>,
        arm: bool,
        work: Self::Work<'turn>,
        flights: &flight::Slots<'d, ID>,
        egress: &mut egress::Storage<'d, ID, A::Send, (), { client::IOV_CAP }, demand::Fallible>,
        runtime: &mut <A::Wire as wire::Spec>::Runtime<'w, 'd, ID>,
        pending: &pending::Queue<'d, ID>,
        turn: schedule::Turn<'_, 'd>,
        driver: &mut driver::life::Lifecycle<'d, impl dope_core::io::Report>,
    ) where
        'w: 'bytes,
        'd: 'turn;
}

impl<'w, 'd: 'w, ID, A, S, E, X> Read<'w, 'd, ID, A, S, E, X> for (input::Borrowed, ())
where
    A: app::Borrowed<'d, ID> + app::Lifecycle<'w, 'd, ID>,
    ID: Identity + 'd,
    A::Continuation: liveness::Inspection<'d, ID, A>,
    A::Requests: send::Policy<'w, 'd, ID, A>,
    A::Failure: fail::Fail<'d, ID, A, S, E::Transport>,
    S: attempt::Control<'d, E::Transport, ID>,
    S::Error: attempt::Report<'d, ID, A>,
    S::Mode: close::Finalize<'d, ID, A, S, E::Transport>,
    E: env::Spec<Wire = A::Wire>,
    E::Transport: dope_net::Transport,
    X: Mode<'d, ID> + liveness::Schedule<'d, ID, <E::Transport as dope_net::Transport>::Prepared>,
{
    type Work<'turn>
        = Reserved<'turn, 'd, batch::Capacity<'d, A::Wire>>
    where
        'd: 'turn;

    fn read<'bytes, 'turn, 'a, const FRESH: bool>(
        context: &mut engine::Context<'_, 'd, ID, A, S, E, X>,
        mut resident: engine::Resident<'a, 'w, 'd, ID, A>,
        mut recv: engine::Receive<'a, 'd, ID, A>,
        mut bytes: slot::Occupied<'bytes, Lease<'d>>,
        receipt: input::Receipt<A::Wire, A::Input>,
        mut arm: bool,
        work: Self::Work<'turn>,
        flights: &flight::Slots<'d, ID>,
        egress: &mut egress::Storage<'d, ID, A::Send, (), { client::IOV_CAP }, demand::Fallible>,
        runtime: &mut <A::Wire as wire::Spec>::Runtime<'w, 'd, ID>,
        pending: &pending::Queue<'d, ID>,
        turn: schedule::Turn<'_, 'd>,
        driver: &mut driver::life::Lifecycle<'d, impl dope_core::io::Report>,
    ) where
        'w: 'bytes,
        'd: 'turn,
    {
        let key = recv.rearm.key();
        let paused = resident.get().control.engine.operations.recv.is_paused();
        let cancel = resident.get().control.engine.operations.recv.has_cancel();
        let quota;
        let parked;
        if let ControlFlow::Break(place) = recv.storage.park::<false>(paused, FRESH) {
            quota = work.empty();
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
                    let quota = work.empty();
                    drop(bytes);
                    drop(receipt);
                    if arm {
                        recv.rearm.queue();
                    }
                    let done = Err(event::Disposition::Control(event::ControlRecv::Discarded {
                        finished: false,
                    }));
                    finish(
                        context, resident, recv, done, flights, egress, runtime, pending, turn,
                        driver,
                    );
                    drop(quota);
                    return;
                }
            };
            let send = if control.engine.operations.sending.is_inflight() {
                None
            } else {
                Some(&mut control.send)
            };
            let quota;
            'live: {
                let done = {
                    let (input, remaining) = 'reserve: {
                        let quota;
                        let done;
                        match <A::Input as input::Mode<A::Wire>>::Ingress::reserve::<ID>(
                            &mut control.wire,
                            send,
                            runtime,
                        ) {
                            reserve::Outcome::Ready(transaction) => {
                                break 'reserve delivery::borrowed::<ID, A::Wire>(
                                    &mut control.engine.discard,
                                    end,
                                    transaction,
                                    bytes.get_mut(),
                                    work,
                                );
                            }
                            reserve::Outcome::Blocked(block) => {
                                drop(end);
                                quota = work.empty();
                                let parked = <A::Input as input::Mode<A::Wire>>::Ingress::wait(
                                    block,
                                    &mut recv.storage,
                                    &mut recv.rearm,
                                    &mut control.engine,
                                    event::Data::new(bytes.into_inner(), receipt),
                                );
                                done = Err(event::Disposition::Parked(parked));
                            }
                            reserve::Outcome::Failed(error) => {
                                quota = work.empty();
                                end.terminal(terminal::Terminal::Failed(error.into()));
                                drop(bytes);
                                drop(receipt);
                                if arm {
                                    recv.rearm.queue();
                                }
                                done =
                                    Err(event::Disposition::Control(event::ControlRecv::NoChunk));
                            }
                        }
                        finish(
                            context, resident, recv, done, flights, egress, runtime, pending, turn,
                            driver,
                        );
                        drop(quota);
                        return;
                    };
                    quota = remaining;
                    if arm {
                        recv.rearm.queue();
                    }
                    match input {
                        Err(control) => Err(event::Disposition::Control(control)),
                        Ok(mut input) => {
                            resident
                                .get_mut()
                                .state
                                .record_recv(driver.driver_ref().clock().now());
                            let done = 'items: {
                                for chunk in &mut input {
                                    let output = {
                                        let (_, queue) = egress.lanes.bind_mut(key);
                                        let connection = &mut **resident.get_mut();
                                        match closing::Callback::new(&connection.state.closing) {
                                            closing::Callback::Ready => {}
                                            closing::Callback::Sealed => {
                                                break 'items receive::Outcome::CloseAfter;
                                            }
                                        }
                                        let id = conn::Id::from_key(key);
                                        let ready = connection.io().wake_target();
                                        let Some(active) = &mut connection.state.phase else {
                                            break 'items receive::Outcome::CloseAfter;
                                        };
                                        let active = state::ActiveMut::<
                                            ID,
                                            A::Wire,
                                            A::Conn,
                                            crate::client::side::Primary<'d, ID>,
                                        > {
                                            id,
                                            active,
                                            closing: &mut connection.state.closing,
                                            ready,
                                            spec: marker::PhantomData,
                                        };
                                        let output = app::Borrowed::chunk(
                                            context.app,
                                            conn::Ctx::new(active, turn.reborrow().app()),
                                            queue,
                                            chunk,
                                            driver.context(),
                                        );
                                        State::reconcile(
                                            &mut connection.state,
                                            output,
                                            &mut connection.control.engine.operations.lifecycle,
                                            &mut connection.control.engine.operations.recv,
                                            &mut connection.control.terminal,
                                            connection.control.engine.establish.ready_handle(),
                                        )
                                    };
                                    let (done, flow) = output.into_parts();
                                    let done = <app::ChunkOutcome as effect::Effect<
                                        'w,
                                        'd,
                                        ID,
                                        A,
                                    >>::apply(
                                        done,
                                        &mut **resident.get_mut(),
                                        &mut recv,
                                        pending,
                                    );
                                    if !matches!(done, receive::Outcome::Failed(_))
                                        && matches!(flow, flow::Flow::Continue(()))
                                    {
                                        let queued = recv.storage.has_queued();
                                        {
                                            let (lane, queue) = egress.lanes.bind_mut(key);
                                            A::Requests::submit_admitted::<false, false, S, E, X>(
                                                context.app,
                                                context.controller,
                                                &mut **resident.get_mut(),
                                                pending.bound(key),
                                                queue,
                                                lane,
                                                &egress.flights,
                                                flights,
                                                context.liveness,
                                                context.target,
                                                queued,
                                                turn.reborrow(),
                                                driver.context(),
                                            );
                                        }
                                        if let Some(reason) = close::ready(
                                            context.app,
                                            &mut **resident.get_mut(),
                                            driver.context(),
                                        ) {
                                            let Some(pair) = close::close_entry(
                                                context,
                                                resident,
                                                recv,
                                                reason,
                                                flights,
                                                egress,
                                                runtime,
                                                pending,
                                                turn.reborrow(),
                                                driver,
                                            ) else {
                                                drop(input);
                                                break 'live;
                                            };
                                            (resident, recv) = pair;
                                        }
                                    }
                                    match done {
                                        receive::Outcome::Continue => {}
                                        done => break 'items done,
                                    }
                                }
                                receive::Outcome::Continue
                            };
                            drop(input);
                            Ok(done)
                        }
                    }
                };

                finish(
                    context, resident, recv, done, flights, egress, runtime, pending, turn, driver,
                );
            }
            drop(bytes);
            drop(receipt);
            drop(quota);

            return;
        }
        let done = Err(event::Disposition::Parked(parked));
        finish(
            context, resident, recv, done, flights, egress, runtime, pending, turn, driver,
        );
        drop(quota);
    }
}

impl<'w, 'd: 'w, ID, A, S, E, X, R: Default> Read<'w, 'd, ID, A, S, E, X> for (input::Retained, R)
where
    A: app::Owned<'w, 'd, ID, R> + app::Lifecycle<'w, 'd, ID>,
    <A::Continuation as app::resume::Mode>::Outcome: effect::Effect<'w, 'd, ID, A>,
    <<A::Wire as wire::Spec>::Receive as wire::receive::Policy<A::Wire>>::Credit:
        delivery::Ownership<A::Wire>,
    ID: Identity + 'd,
    A::Continuation: liveness::Inspection<'d, ID, A>,
    A::Requests: send::Policy<'w, 'd, ID, A>,
    A::Failure: fail::Fail<'d, ID, A, S, E::Transport>,
    S: attempt::Control<'d, E::Transport, ID>,
    S::Error: attempt::Report<'d, ID, A>,
    S::Mode: close::Finalize<'d, ID, A, S, E::Transport>,
    E: env::Spec<Wire = A::Wire>,
    E::Transport: dope_net::Transport,
    X: Mode<'d, ID> + liveness::Schedule<'d, ID, <E::Transport as dope_net::Transport>::Prepared>,
{
    type Work<'turn>
        = Single<'turn, 'd>
    where
        'd: 'turn;

    fn read<'bytes, 'turn, 'a, const FRESH: bool>(
        context: &mut engine::Context<'_, 'd, ID, A, S, E, X>,
        mut resident: engine::Resident<'a, 'w, 'd, ID, A>,
        mut recv: engine::Receive<'a, 'd, ID, A>,
        mut bytes: slot::Occupied<'bytes, Lease<'d>>,
        receipt: input::Receipt<A::Wire, A::Input>,
        mut arm: bool,
        work: Self::Work<'turn>,
        flights: &flight::Slots<'d, ID>,
        egress: &mut egress::Storage<'d, ID, A::Send, (), { client::IOV_CAP }, demand::Fallible>,
        runtime: &mut <A::Wire as wire::Spec>::Runtime<'w, 'd, ID>,
        pending: &pending::Queue<'d, ID>,
        turn: schedule::Turn<'_, 'd>,
        driver: &mut driver::life::Lifecycle<'d, impl dope_core::io::Report>,
    ) where
        'w: 'bytes,
        'd: 'turn,
    {
        let _ = work;
        let key = recv.rearm.key();
        let paused = resident.get().control.engine.operations.recv.is_paused();
        let cancel = resident.get().control.engine.operations.recv.has_cancel();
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
                    let done = Err(event::Disposition::Control(event::ControlRecv::Discarded {
                        finished: false,
                    }));
                    finish(
                        context, resident, recv, done, flights, egress, runtime, pending, turn,
                        driver,
                    );
                    return;
                }
            };
            let send = if control.engine.operations.sending.is_inflight() {
                None
            } else {
                Some(&mut control.send)
            };
            let input = 'reserve: {
                let done;
                match <A::Input as input::Mode<A::Wire>>::Ingress::reserve::<ID>(
                    &mut control.wire,
                    send,
                    runtime,
                ) {
                    reserve::Outcome::Ready(transaction) => {
                        break 'reserve ({
                            let (remaining, finished) =
                                <<A::Wire as wire::Spec>::Receive as wire::receive::Policy<
                                    A::Wire,
                                >>::Discard::consume(
                                    &mut control.engine.discard, bytes.get_mut()
                                );
                            if remaining.is_zero() {
                                drop(bytes);
                                drop(transaction);
                                drop(end);
                                Err(event::ControlRecv::Discarded { finished })
                            } else {
                                match <<<A::Wire as wire::Spec>::Receive as wire::receive::Policy<
                                    A::Wire,
                                >>::Credit as delivery::Ownership<A::Wire>>::arm::<ID>(
                                    <A::Input as input::Mode<A::Wire>>::Ingress::binding(
                                        &recv.storage,
                                    ),
                                    key.target().dispatch(),
                                    ready.target(),
                                ) {
                                    Ok(credit) => {
                                        let item = <A::Wire as wire::Spec>::Receive::read_lease::<ID>(
                                            transaction,
                                            bytes.into_inner(),
                                            end,
                                        );
                                        <<<A::Wire as wire::Spec>::Receive as wire::receive::Policy<A::Wire>>::Credit
                            as delivery::Ownership<A::Wire>>::finish::<ID>(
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
                        let parked = <A::Input as input::Mode<A::Wire>>::Ingress::wait(
                            block,
                            &mut recv.storage,
                            &mut recv.rearm,
                            &mut control.engine,
                            event::Data::new(bytes.into_inner(), receipt),
                        );
                        done = Err(event::Disposition::Parked(parked));
                    }
                    reserve::Outcome::Failed(error) => {
                        end.terminal(terminal::Terminal::Failed(error.into()));
                        drop(bytes);
                        drop(receipt);
                        if arm {
                            recv.rearm.queue();
                        }
                        done = Err(event::Disposition::Control(event::ControlRecv::NoChunk));
                    }
                }
                finish(
                    context, resident, recv, done, flights, egress, runtime, pending, turn, driver,
                );
                return;
            };
            if arm {
                recv.rearm.queue();
            }
            let done = match input {
                Err(control) => {
                    drop(receipt);
                    Err(event::Disposition::Control(control))
                }
                Ok(input) => {
                    let output = {
                        let (_, queue) = egress.lanes.bind_mut(key);
                        let connection = &mut **resident.get_mut();
                        connection
                            .state
                            .record_recv(driver.driver_ref().clock().now());
                        match closing::Callback::new(&connection.state.closing) {
                            closing::Callback::Ready => {}
                            closing::Callback::Sealed => {
                                drop(input);
                                drop(receipt);
                                finish(
                                    context,
                                    resident,
                                    recv,
                                    Ok(receive::Outcome::CloseAfter),
                                    flights,
                                    egress,
                                    runtime,
                                    pending,
                                    turn,
                                    driver,
                                );
                                return;
                            }
                        }
                        let id = conn::Id::from_key(key);
                        let ready = connection.io().wake_target();
                        let Some(active) = &mut connection.state.phase else {
                            drop(input);
                            drop(receipt);
                            finish(
                                context,
                                resident,
                                recv,
                                Ok(receive::Outcome::CloseAfter),
                                flights,
                                egress,
                                runtime,
                                pending,
                                turn,
                                driver,
                            );
                            return;
                        };
                        let active = state::ActiveMut::<
                            ID,
                            A::Wire,
                            A::Conn,
                            crate::client::side::Primary<'d, ID>,
                        > {
                            id,
                            active,
                            closing: &mut connection.state.closing,
                            ready,
                            spec: marker::PhantomData,
                        };
                        let receipt = <<A::Wire as wire::Spec>::Receive as wire::receive::Policy<
                            A::Wire,
                        >>::Publication::publish(
                            receipt,
                            context.app,
                            active.id(),
                            active.conn(),
                            driver.context().region_token(),
                        );
                        let output = app::Owned::chunk(
                            context.app,
                            conn::Ctx::new(active, turn.reborrow().app()),
                            queue,
                            input,
                            receipt,
                            driver.context(),
                        );
                        State::reconcile(
                            &mut connection.state,
                            output,
                            &mut connection.control.engine.operations.lifecycle,
                            &mut connection.control.engine.operations.recv,
                            &mut connection.control.terminal,
                            connection.control.engine.establish.ready_handle(),
                        )
                    };
                    let (done, flow) = output.into_parts();
                    let done =
                        <<A::Continuation as app::resume::Mode>::Outcome as effect::Effect<
                            'w,
                            'd,
                            ID,
                            A,
                        >>::apply(
                            done, &mut **resident.get_mut(), &mut recv, pending
                        );
                    if !matches!(done, receive::Outcome::Failed(_))
                        && matches!(flow, flow::Flow::Continue(()))
                    {
                        let queued = recv.storage.has_queued();
                        {
                            let (lane, queue) = egress.lanes.bind_mut(key);
                            A::Requests::submit_admitted::<false, false, S, E, X>(
                                context.app,
                                context.controller,
                                &mut **resident.get_mut(),
                                pending.bound(key),
                                queue,
                                lane,
                                &egress.flights,
                                flights,
                                context.liveness,
                                context.target,
                                queued,
                                turn.reborrow(),
                                driver.context(),
                            );
                        }
                        if let Some(reason) =
                            close::ready(context.app, &mut **resident.get_mut(), driver.context())
                        {
                            let Some(pair) = close::close_entry(
                                context,
                                resident,
                                recv,
                                reason,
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
                        }
                    }
                    Ok(done)
                }
            };
            finish(
                context, resident, recv, done, flights, egress, runtime, pending, turn, driver,
            );

            return;
        }
        let done = Err(event::Disposition::Parked(parked));
        finish(
            context, resident, recv, done, flights, egress, runtime, pending, turn, driver,
        );
    }
}

pub(in crate::client::conn::engine) fn control<
    'event,
    'a,
    'w,
    'd: 'w,
    const FRESH: bool,
    const EOF: bool,
    ID,
    A,
    S,
    E,
    X,
    T,
>(
    context: &mut engine::Context<'_, 'd, ID, A, S, E, X>,
    mut resident: engine::Resident<'a, 'w, 'd, ID, A>,
    mut recv: engine::Receive<'a, 'd, ID, A>,
    value: slot::Occupied<
        'event,
        dope_core::io::event::net::recv::Completion<'d, dope_core::driver::route::Route, T>,
    >,
    flights: &flight::Slots<'d, ID>,
    egress: &mut egress::Storage<'d, ID, A::Send, (), { client::IOV_CAP }, demand::Fallible>,
    runtime: &mut <A::Wire as wire::Spec>::Runtime<'w, 'd, ID>,
    pending: &pending::Queue<'d, ID>,
    turn: schedule::Turn<'_, 'd>,
    driver: &mut driver::life::Lifecycle<'d, impl dope_core::io::Report>,
) where
    A: app::Receive<'d, ID> + app::Lifecycle<'w, 'd, ID>,
    T: crate::network::connection::pool::recv::receiver::observed::Control<'d, EOF>,
    ID: Identity + 'd,
    A::Continuation: liveness::Inspection<'d, ID, A>,
    A::Requests: send::Policy<'w, 'd, ID, A>,
    A::Failure: fail::Fail<'d, ID, A, S, E::Transport>,
    S: attempt::Control<'d, E::Transport, ID>,
    S::Error: attempt::Report<'d, ID, A>,
    S::Mode: close::Finalize<'d, ID, A, S, E::Transport>,
    E: env::Spec<Wire = A::Wire>,
    E::Transport: dope_net::Transport,
    X: Mode<'d, ID> + liveness::Schedule<'d, ID, <E::Transport as dope_net::Transport>::Prepared>,
{
    use crate::network::connection::pool::recv::receiver::observed;
    let token = value.token();
    let flow = value.flow();
    let next = 'receive: {
        let control = &mut resident.get_mut().control;
        let (arm, end, paused, follows_queue) = match observed::observe::<FRESH, EOF, ID, A::Wire, T>(
            control,
            pending.bound(recv.rearm.key()),
            token,
            flow,
        ) {
            Ok(Some(admitted)) => admitted,
            Ok(None) => {
                if T::REPORT_STOP {
                    driver.receive_result(token, flow, T::result(value.value()));
                }
                return;
            }
            Err(cause) => {
                driver.receive_result(token, flow, T::result(value.value()));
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
                        driver.receive_result(token, flow, T::result(value.value()));
                        drop(value);
                        event::ParkRecv::Failed(error)
                    }
                };
                break 'receive Err(event::Disposition::Parked(parked));
            }
        }
        let (_, _, payload) = value.into_inner().into_parts();
        match T::apply::<FRESH, ID, A::Wire>(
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
        context, resident, recv, next, flights, egress, runtime, pending, turn, driver,
    );
}
