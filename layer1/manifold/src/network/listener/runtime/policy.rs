use std::{ops::ControlFlow, pin};

use crate::network::connection::pool::recv::{delivery, storage::queue::Ops as _};
use crate::network::wire::receive::reserve;
use crate::network::wire::terminal;

use crate::network::connection::pool::recv::input;

use crate::{
    app::receive::Outcome,
    network::{
        connection::{
            egress,
            event::{self, ParkError},
            pool::pending,
            slot::types,
        },
        listener::{
            conn, handler,
            runtime::accept::Accept,
            writer::{self, deadline, memory, phase},
        },
        wire,
    },
};
use dope_core::driver::{self, retained::flight, route::Identity, schedule};

pub(in crate::network::listener) fn data<
    'a,
    'bytes,
    'turn,
    'watch,
    'w: 'a,
    'd: 'w + 'bytes + 'turn,
    const FRESH: bool,
    ID: Identity + 'd,
    A,
>(
    resident: writer::Resident<'a, 'w, 'd, ID, A>,
    mut recv: writer::Receive<'a, 'w, 'd, ID, A>,
    bytes: o3::mem::slot::Occupied<'bytes, dope_core::io::recv::Lease<'d>>,
    arm: bool,
    work: &mut <A::Input as Input<A::Wire>>::Work<'turn, 'd>,
    authority: &<A::Input as crate::app::receive::Resources>::Authority<'d>,
    app: pin::Pin<&mut A>,
    accept: pin::Pin<&mut Accept<'watch, 'd, ID>>,
    deadlines: &mut deadline::Schedule<'d, ID>,
    writes: &mut memory::Arena<'d, ID, A::Egress, A::EgressTag>,
    flights: &flight::Slots<'d, ID>,
    egress: &mut egress::Storage<
        'd,
        ID,
        writer::Payload<A::Egress>,
        A::EgressTag,
        { crate::network::listener::IOV_CAP },
        writer::Reserve<A::EgressMode>,
        conn::state::Control<'d, A::Egress, A::EgressTag>,
    >,
    runtime: &mut <A::Wire as wire::Spec>::Runtime<'w, 'd, ID>,
    pending: &pending::Queue<'d, ID>,
    turn: schedule::Turn<'_, 'd>,
    driver: &mut driver::life::Lifecycle<'d, impl dope_core::io::Report>,
) where
    A: handler::Application<'w, 'd, ID>,
    A::Input: Input<A::Wire>,
{
    let source = &resident.get().control;
    let paused = source.engine.operations.recv.is_paused();
    let cancel = source.engine.operations.recv.has_cancel();
    let parked;
    if let ControlFlow::Break(place) = recv.storage.park::<false>(paused, FRESH) {
        A::Input::discard(work);
        parked = match place {
            Ok(vacant) => {
                vacant.append(event::Completion::Data(event::Data::new(
                    bytes.into_inner(),
                    (),
                )));
                if cancel {
                    recv.rearm.queue();
                }
                event::ParkRecv::Deferred
            }
            Err(cause) => {
                drop(bytes);
                event::ParkRecv::Failed(cause)
            }
        };
    } else {
        A::Input::read(
            resident, recv, bytes, arm, work, authority, app, accept, deadlines, writes, flights,
            egress, runtime, pending, turn, driver,
        );
        return;
    }
    writer::received::<ID, A>(
        resident,
        recv,
        Err(event::Disposition::Parked(parked)),
        app,
        accept,
        deadlines,
        writes,
        flights,
        egress,
        runtime,
        pending,
        turn,
        driver,
    );
}

pub(in crate::network::listener) fn native<
    'event,
    'a,
    'watch,
    'w: 'a,
    'd: 'w + 'event,
    const FRESH: bool,
    const EOF: bool,
    ID: Identity + 'd,
    A,
    T,
>(
    mut resident: writer::Resident<'a, 'w, 'd, ID, A>,
    mut recv: writer::Receive<'a, 'w, 'd, ID, A>,
    value: o3::mem::slot::Occupied<
        'event,
        dope_core::io::event::net::recv::Completion<'d, dope_core::driver::route::Route, T>,
    >,
    app: pin::Pin<&mut A>,
    accept: pin::Pin<&mut Accept<'watch, 'd, ID>>,
    deadlines: &mut deadline::Schedule<'d, ID>,
    writes: &mut memory::Arena<'d, ID, A::Egress, A::EgressTag>,
    flights: &flight::Slots<'d, ID>,
    egress: &mut egress::Storage<
        'd,
        ID,
        writer::Payload<A::Egress>,
        A::EgressTag,
        { crate::network::listener::IOV_CAP },
        writer::Reserve<A::EgressMode>,
        conn::state::Control<'d, A::Egress, A::EgressTag>,
    >,
    runtime: &mut <A::Wire as wire::Spec>::Runtime<'w, 'd, ID>,
    pending: &pending::Queue<'d, ID>,
    turn: schedule::Turn<'_, 'd>,
    driver: &mut driver::life::Lifecycle<'d, impl dope_core::io::Report>,
) where
    A: handler::Application<'w, 'd, ID>,
    T: crate::network::connection::pool::recv::receiver::observed::Control<'d, EOF>,
{
    use crate::network::connection::pool::recv::receiver::observed;
    let token = value.token();
    let flow = value.flow();
    let key = recv.rearm.key();
    let result = 'receive: {
        let source = &mut resident.get_mut().control;
        let (arm, end, paused, follows) = match observed::observe::<FRESH, EOF, ID, A::Wire, T>(
            source,
            pending.bound(key),
            token,
            flow,
        ) {
            Ok(Some(state)) => state,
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
        match recv.storage.park::<true>(paused, follows) {
            ControlFlow::Continue(()) => {}
            ControlFlow::Break(Err(cause)) => {
                driver.receive_result(token, flow, T::result(value.value()));
                drop(value);
                break 'receive Err(event::Disposition::Parked(event::ParkRecv::Failed(cause)));
            }
            ControlFlow::Break(Ok(vacant)) => {
                vacant.append(T::queued(value.into_inner()));
                if source.engine.operations.recv.has_cancel() {
                    recv.rearm.queue();
                }
                break 'receive Err(event::Disposition::Parked(event::ParkRecv::Deferred));
            }
        }
        let (_, _, payload) = value.into_inner().into_parts();
        match T::apply::<FRESH, ID, A::Wire>(
            payload,
            source,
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
    writer::received::<ID, A>(
        resident, recv, result, app, accept, deadlines, writes, flights, egress, runtime, pending,
        turn, driver,
    );
}

mod raw {
    use super::{
        Accept, Identity, Input, Outcome, conn, deadline, driver, egress, event, flight, handler,
        input, memory, pending, phase, pin, reserve, schedule, terminal, types, wire, writer,
    };
    use wire::receive::reserve::Kind as _;

    impl<W, I> Input<W> for I
    where
        W: wire::Spec,
        I: crate::app::receive::Batch
            + crate::app::receive::Mode<W>
            + input::Mode<W, Kind = input::Borrowed>,
    {
        type Work<'turn, 'd: 'turn>
            = o3::mem::raw::Shared<'turn, schedule::app::Domain<'d>, o3::mem::lease::Open>
        where
            W: 'd;

        fn reserve<'turn, 'd: 'turn>(
            work: schedule::app::Work<'turn, 'd>,
            prior: bool,
        ) -> schedule::Capacity<Self::Work<'turn, 'd>>
        where
            W: 'd,
        {
            let max = const {
                let max = <<W::Receive as wire::receive::Policy<W>>::Batch<'d>
                    as wire::receive::raw::Batch>::MAX_ITEMS;
                assert!(max.get() <= 32);
                max
            };
            schedule::app::batch::reserve(work, max, prior)
        }

        fn discard<'turn, 'd: 'turn>(work: &mut Self::Work<'turn, 'd>)
        where
            W: 'd,
        {
            let max = <<W::Receive as wire::receive::Policy<W>>::Batch<'d>
                as wire::receive::raw::Batch>::MAX_ITEMS;
            // SAFETY: this native path has not called the batch producer.
            unsafe { work.settle(max.get() - 1) };
        }

        fn read<'a, 'bytes, 'turn, 'watch, 'w: 'a, 'd: 'w + 'bytes + 'turn, ID: Identity + 'd, A>(
            mut resident: writer::Resident<'a, 'w, 'd, ID, A>,
            mut recv: writer::Receive<'a, 'w, 'd, ID, A>,
            mut bytes: o3::mem::slot::Occupied<'bytes, dope_core::io::recv::Lease<'d>>,
            mut arm: bool,
            work: &mut Self::Work<'turn, 'd>,
            _authority: &Self::Authority<'d>,
            mut app: pin::Pin<&mut A>,
            accept: pin::Pin<&mut Accept<'watch, 'd, ID>>,
            deadlines: &mut deadline::Schedule<'d, ID>,
            writes: &mut memory::Arena<'d, ID, A::Egress, A::EgressTag>,
            flights: &flight::Slots<'d, ID>,
            egress: &mut egress::Storage<
                'd,
                ID,
                writer::Payload<A::Egress>,
                A::EgressTag,
                { crate::network::listener::IOV_CAP },
                writer::Reserve<A::EgressMode>,
                conn::state::Control<'d, A::Egress, A::EgressTag>,
            >,
            runtime: &mut W::Runtime<'w, 'd, ID>,
            pending: &pending::Queue<'d, ID>,
            turn: schedule::Turn<'_, 'd>,
            driver: &mut driver::life::Lifecycle<'d, impl dope_core::io::Report>,
        ) where
            W: 'w + 'd,
            A: handler::Application<'w, 'd, ID, Wire = W, Input = Self>,
        {
            let max = <<W::Receive as wire::receive::Policy<W>>::Batch<'d>
                as wire::receive::raw::Batch>::MAX_ITEMS.get();
            let unused = 'read: {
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
                        if arm {
                            recv.rearm.queue();
                        }
                        let done =
                            Err(event::Disposition::Control(event::ControlRecv::Discarded {
                                finished: false,
                            }));
                        writer::received::<ID, A>(
                            resident, recv, done, app, accept, deadlines, writes, flights, egress,
                            runtime, pending, turn, driver,
                        );
                        break 'read max - 1;
                    }
                };
                let transaction = 'ready: {
                    let cause = 'failed: {
                        let block = 'blocked: {
                            let send = if control.engine.operations.sending.is_inflight() {
                                None
                            } else {
                                Some(&mut control.send)
                            };
                            let reserved = wire::receive::Reserve::<W>::reserve::<ID>(
                                &mut control.wire,
                                send,
                                runtime,
                            );
                            match reserved {
                                reserve::Outcome::Ready(transaction) => break 'ready transaction,
                                reserve::Outcome::Blocked(block) => break 'blocked block,
                                reserve::Outcome::Failed(cause) => break 'failed cause,
                            }
                        };
                        drop(end);
                        let parked = wire::receive::Reserve::<W>::wait::<ID, (), Self::Storage>(
                            block,
                            &mut recv.storage,
                            &mut recv.rearm,
                            &mut control.engine,
                            event::Data::new(bytes.into_inner(), ()),
                        );
                        let done = Err(event::Disposition::Parked(parked));
                        writer::received::<ID, A>(
                            resident, recv, done, app, accept, deadlines, writes, flights, egress,
                            runtime, pending, turn, driver,
                        );
                        break 'read max - 1;
                    };
                    end.terminal(terminal::Terminal::Failed(cause.into()));
                    drop(bytes);
                    if arm {
                        recv.rearm.queue();
                    }
                    let done = Err(event::Disposition::Control(event::ControlRecv::NoChunk));
                    writer::received::<ID, A>(
                        resident, recv, done, app, accept, deadlines, writes, flights, egress,
                        runtime, pending, turn, driver,
                    );
                    break 'read max - 1;
                };
                let cause = 'consume: {
                    let native = bytes.get_mut();
                    let (remaining, finished) =
                        <<W::Receive as wire::receive::Policy<W>>::Discard
                            as wire::receive::discard::Policy>::consume(
                                &mut control.engine.discard,
                                native,
                            );
                    if remaining.is_zero() {
                        drop(transaction);
                        drop(end);
                        if arm {
                            recv.rearm.queue();
                        }
                        break 'consume event::Disposition::Control(
                            event::ControlRecv::Discarded { finished },
                        );
                    }
                    let mut input = <W::Receive as wire::receive::Policy<W>>::process::<ID>(
                        transaction,
                        native.as_mut_slice(),
                        end,
                    );
                    let count = std::iter::ExactSizeIterator::len(&input);
                    if count == 0 {
                        drop(input);
                        if arm {
                            recv.rearm.queue();
                        }
                        break 'consume event::Disposition::Control(event::ControlRecv::NoChunk);
                    }
                    if arm {
                        recv.rearm.queue();
                    }
                    let key = recv.rearm.key();
                    let (output, queue) = egress.lanes.bind_mut(key);
                    let (step, after_eof) = {
                        let connection = resident.get_mut();
                        let types::Connection {
                            control: source,
                            state,
                        } = &mut **connection;
                        let mut scope = conn::Ctx {
                            schedule: source.has_owner().then_some(&mut *deadlines),
                            source,
                            state: &mut *output,
                            writes: &mut *writes,
                            slots: flights,
                            pending: pending.bound(key),
                            queue,
                            work: turn.reborrow().app(),
                        };
                        if scope.source.terminal.has_send() {
                            scope.pending.wake();
                        }
                        if let Some(schedule) = scope.schedule.as_deref_mut() {
                            schedule.progress(scope.source, driver.driver_ref().clock().now());
                        }
                        let done = 'items: {
                            for chunk in &mut input {
                                match A::receive(
                                    app.as_mut(),
                                    &mut state.conn,
                                    scope.reborrow(),
                                    chunk,
                                    driver.context(),
                                ) {
                                    Outcome::Continue => {}
                                    done @ (Outcome::CloseAfter | Outcome::Failed(_)) => {
                                        break 'items done;
                                    }
                                }
                            }
                            Outcome::Continue
                        };
                        drop(input);
                        phase::received(
                            Ok(done),
                            app.as_mut(),
                            &mut state.conn,
                            scope,
                            &egress.flights,
                            driver.context(),
                        )
                    };
                    writer::finish::<false, ID, A>(
                        resident, recv, step, after_eof, app, accept, deadlines, writes, flights,
                        output, queue, runtime, pending, turn, driver,
                    );
                    drop(bytes);
                    break 'read max - count.max(1);
                };
                writer::received::<ID, A>(
                    resident,
                    recv,
                    Err(cause),
                    app,
                    accept,
                    deadlines,
                    writes,
                    flights,
                    egress,
                    runtime,
                    pending,
                    turn,
                    driver,
                );
                drop(bytes);
                max - 1
            };
            // SAFETY: this root reserved the same fixed MAX and owns the exact batch count.
            unsafe { work.settle(unused) };
        }
    }
}

impl<W: wire::Spec, const G: bool> Input<W> for crate::app::receive::Scoped<G> {
    type Work<'turn, 'd: 'turn>
        = ()
    where
        W: 'd;

    fn reserve<'turn, 'd: 'turn>(
        work: schedule::app::Work<'turn, 'd>,
        prior: bool,
    ) -> schedule::Capacity<Self::Work<'turn, 'd>>
    where
        W: 'd,
    {
        if prior && work.permit().is_none() {
            schedule::Capacity::Exhausted
        } else {
            schedule::Capacity::Available(())
        }
    }

    fn discard<'turn, 'd: 'turn>(_: &mut Self::Work<'turn, 'd>)
    where
        W: 'd,
    {
    }

    fn read<'a, 'bytes, 'turn, 'watch, 'w: 'a, 'd: 'w + 'bytes + 'turn, ID: Identity + 'd, A>(
        mut resident: writer::Resident<'a, 'w, 'd, ID, A>,
        mut recv: writer::Receive<'a, 'w, 'd, ID, A>,
        bytes: o3::mem::slot::Occupied<'bytes, dope_core::io::recv::Lease<'d>>,
        arm: bool,
        _work: &mut Self::Work<'turn, 'd>,
        authority: &Self::Authority<'d>,
        mut app: pin::Pin<&mut A>,
        accept: pin::Pin<&mut Accept<'watch, 'd, ID>>,
        deadlines: &mut deadline::Schedule<'d, ID>,
        writes: &mut memory::Arena<'d, ID, A::Egress, A::EgressTag>,
        flights: &flight::Slots<'d, ID>,
        egress: &mut egress::Storage<
            'd,
            ID,
            writer::Payload<A::Egress>,
            A::EgressTag,
            { crate::network::listener::IOV_CAP },
            writer::Reserve<A::EgressMode>,
            conn::state::Control<'d, A::Egress, A::EgressTag>,
        >,
        runtime: &mut W::Runtime<'w, 'd, ID>,
        pending: &pending::Queue<'d, ID>,
        turn: schedule::Turn<'_, 'd>,
        driver: &mut driver::life::Lifecycle<'d, impl dope_core::io::Report>,
    ) where
        W: 'w + 'd,
        A: handler::Application<'w, 'd, ID, Wire = W, Input = Self>,
    {
        let mut chunk = match delivery::read_native::<ID, W, Self, wire::receive::mode::Disabled>(
            &mut resident.get_mut().control,
            &mut recv,
            bytes,
            arm,
            runtime,
        ) {
            Ok(chunk) => chunk,
            Err(cause) => {
                writer::received::<ID, A>(
                    resident,
                    recv,
                    Err(cause),
                    app,
                    accept,
                    deadlines,
                    writes,
                    flights,
                    egress,
                    runtime,
                    pending,
                    turn,
                    driver,
                );
                return;
            }
        };
        let key = recv.rearm.key();
        let (output, queue) = egress.lanes.bind_mut(key);
        let (step, after_eof) = {
            let (connection, stored) = resident.split();
            let types::Connection {
                control: source,
                state,
            } = &mut **connection;
            let mut scope = conn::Ctx {
                schedule: source.has_owner().then_some(&mut *deadlines),
                source,
                state: &mut *output,
                writes: &mut *writes,
                slots: flights,
                pending: pending.bound(key),
                queue,
                work: turn.reborrow().app(),
            };
            match scoped_call(
                &mut chunk,
                authority,
                app.as_mut(),
                &mut state.conn,
                &mut scope,
                driver.context(),
            ) {
                Ok(done) => {
                    drop(chunk);
                    phase::received(
                        Ok(done),
                        app.as_mut(),
                        &mut state.conn,
                        scope,
                        &egress.flights,
                        driver.context(),
                    )
                }
                Err(wait) => {
                    drop(wait);
                    if let Some(vacant) = stored.vacant() {
                        vacant.insert(chunk);
                        (
                            ControlFlow::Continue(phase::pending(
                                app.as_mut(),
                                &mut state.conn,
                                scope,
                                &mut recv,
                                &egress.flights,
                                driver.context(),
                            )),
                            false,
                        )
                    } else {
                        drop(chunk);
                        phase::received(
                            Err(event::Disposition::Parked(event::ParkRecv::Failed(
                                ParkError::Occupied,
                            ))),
                            app.as_mut(),
                            &mut state.conn,
                            scope,
                            &egress.flights,
                            driver.context(),
                        )
                    }
                }
            }
        };
        writer::finish::<false, ID, A>(
            resident, recv, step, after_eof, app, accept, deadlines, writes, flights, output,
            queue, runtime, pending, turn, driver,
        );
    }

    fn replay<'a, 'watch, 'w: 'a, 'd: 'w, ID: Identity + 'd, A>(
        mut resident: writer::Resident<'a, 'w, 'd, ID, A>,
        mut recv: writer::Receive<'a, 'w, 'd, ID, A>,
        authority: &Self::Authority<'d>,
        mut app: pin::Pin<&mut A>,
        accept: pin::Pin<&mut Accept<'watch, 'd, ID>>,
        deadlines: &mut deadline::Schedule<'d, ID>,
        writes: &mut memory::Arena<'d, ID, A::Egress, A::EgressTag>,
        flights: &flight::Slots<'d, ID>,
        egress: &mut egress::Storage<
            'd,
            ID,
            writer::Payload<A::Egress>,
            A::EgressTag,
            { crate::network::listener::IOV_CAP },
            writer::Reserve<A::EgressMode>,
            conn::state::Control<'d, A::Egress, A::EgressTag>,
        >,
        runtime: &mut W::Runtime<'w, 'd, ID>,
        pending: &pending::Queue<'d, ID>,
        turn: schedule::Turn<'_, 'd>,
        driver: &mut driver::life::Lifecycle<'d, impl dope_core::io::Report>,
    ) -> bool
    where
        W: 'w + 'd,
        A: handler::Application<'w, 'd, ID, Wire = W, Input = Self>,
    {
        let key = recv.rearm.key();
        let (output, queue) = egress.lanes.bind_mut(key);
        let (connection, stored) = resident.split();
        let Some(mut chunk) = stored.occupied() else {
            return false;
        };
        let types::Connection {
            control: source,
            state,
        } = &mut **connection;
        let mut scope = conn::Ctx {
            schedule: source.has_owner().then_some(&mut *deadlines),
            source,
            state: &mut *output,
            writes: &mut *writes,
            slots: flights,
            pending: pending.bound(key),
            queue,
            work: turn.reborrow().app(),
        };
        match scoped_call(
            chunk.get_mut(),
            authority,
            app.as_mut(),
            &mut state.conn,
            &mut scope,
            driver.context(),
        ) {
            Ok(done) => {
                chunk.clear();
                let (step, after_eof) = phase::received(
                    Ok(done),
                    app.as_mut(),
                    &mut state.conn,
                    scope,
                    &egress.flights,
                    driver.context(),
                );
                writer::finish::<true, ID, A>(
                    resident, recv, step, after_eof, app, accept, deadlines, writes, flights,
                    output, queue, runtime, pending, turn, driver,
                )
            }
            Err(wait) => {
                drop(wait);
                drop(chunk);
                let unheld = phase::pending(
                    app.as_mut(),
                    &mut state.conn,
                    scope,
                    &mut recv,
                    &egress.flights,
                    driver.context(),
                );
                writer::finish::<false, ID, A>(
                    resident,
                    recv,
                    ControlFlow::Continue(unheld),
                    false,
                    app,
                    accept,
                    deadlines,
                    writes,
                    flights,
                    output,
                    queue,
                    runtime,
                    pending,
                    turn,
                    driver,
                );
                false
            }
        }
    }
}

impl<W: wire::Spec> Input<W> for crate::app::receive::Owned
where
    <W::Receive as wire::receive::Policy<W>>::Credit:
        delivery::Ownership<W, input::Ingress<W, Self>>,
{
    type Work<'turn, 'd: 'turn>
        = ()
    where
        W: 'd;

    fn reserve<'turn, 'd: 'turn>(
        work: schedule::app::Work<'turn, 'd>,
        prior: bool,
    ) -> schedule::Capacity<Self::Work<'turn, 'd>>
    where
        W: 'd,
    {
        if prior && work.permit().is_none() {
            schedule::Capacity::Exhausted
        } else {
            schedule::Capacity::Available(())
        }
    }

    fn discard<'turn, 'd: 'turn>(_: &mut Self::Work<'turn, 'd>)
    where
        W: 'd,
    {
    }

    fn read<'a, 'bytes, 'turn, 'watch, 'w: 'a, 'd: 'w + 'bytes + 'turn, ID: Identity + 'd, A>(
        mut resident: writer::Resident<'a, 'w, 'd, ID, A>,
        mut recv: writer::Receive<'a, 'w, 'd, ID, A>,
        bytes: o3::mem::slot::Occupied<'bytes, dope_core::io::recv::Lease<'d>>,
        arm: bool,
        _work: &mut Self::Work<'turn, 'd>,
        _authority: &Self::Authority<'d>,
        mut app: pin::Pin<&mut A>,
        accept: pin::Pin<&mut Accept<'watch, 'd, ID>>,
        deadlines: &mut deadline::Schedule<'d, ID>,
        writes: &mut memory::Arena<'d, ID, A::Egress, A::EgressTag>,
        flights: &flight::Slots<'d, ID>,
        egress: &mut egress::Storage<
            'd,
            ID,
            writer::Payload<A::Egress>,
            A::EgressTag,
            { crate::network::listener::IOV_CAP },
            writer::Reserve<A::EgressMode>,
            conn::state::Control<'d, A::Egress, A::EgressTag>,
        >,
        runtime: &mut W::Runtime<'w, 'd, ID>,
        pending: &pending::Queue<'d, ID>,
        turn: schedule::Turn<'_, 'd>,
        driver: &mut driver::life::Lifecycle<'d, impl dope_core::io::Report>,
    ) where
        W: 'w + 'd,
        A: handler::Application<'w, 'd, ID, Wire = W, Input = Self>,
    {
        let input = match delivery::read_native::<
            ID,
            W,
            Self,
            <W::Receive as wire::receive::Policy<W>>::Credit,
        >(
            &mut resident.get_mut().control,
            &mut recv,
            bytes,
            arm,
            runtime,
        ) {
            Ok(input) => input,
            Err(cause) => {
                writer::received::<ID, A>(
                    resident,
                    recv,
                    Err(cause),
                    app,
                    accept,
                    deadlines,
                    writes,
                    flights,
                    egress,
                    runtime,
                    pending,
                    turn,
                    driver,
                );
                return;
            }
        };
        let key = recv.rearm.key();
        let (output, queue) = egress.lanes.bind_mut(key);
        let (step, after_eof) = {
            let connection = resident.get_mut();
            let types::Connection {
                control: source,
                state,
            } = &mut **connection;
            let mut scope = conn::Ctx {
                schedule: source.has_owner().then_some(&mut *deadlines),
                source,
                state: &mut *output,
                writes: &mut *writes,
                slots: flights,
                pending: pending.bound(key),
                queue,
                work: turn.reborrow().app(),
            };
            if scope.source.terminal.has_send() {
                scope.pending.wake();
            }
            if let Some(schedule) = scope.schedule.as_deref_mut() {
                schedule.progress(scope.source, driver.driver_ref().clock().now());
            }
            let done = A::receive::<
                <<<A::Wire as wire::Spec>::Receive as wire::receive::Policy<A::Wire>>::Batch<'_>
                    as Iterator>::Item,
            >(app.as_mut(), &mut state.conn, scope.reborrow(), input, driver.context());
            phase::received(
                Ok(done),
                app.as_mut(),
                &mut state.conn,
                scope,
                &egress.flights,
                driver.context(),
            )
        };
        writer::finish::<false, ID, A>(
            resident, recv, step, after_eof, app, accept, deadlines, writes, flights, output,
            queue, runtime, pending, turn, driver,
        );
    }
}

pub(in crate::network::listener) trait Input<W: wire::Spec>:
    crate::app::receive::Mode<W>
{
    type Work<'turn, 'd: 'turn>
    where
        W: 'd;

    fn reserve<'turn, 'd: 'turn>(
        work: schedule::app::Work<'turn, 'd>,
        prior: bool,
    ) -> schedule::Capacity<Self::Work<'turn, 'd>>
    where
        W: 'd;

    fn discard<'turn, 'd: 'turn>(work: &mut Self::Work<'turn, 'd>)
    where
        W: 'd;

    fn read<'a, 'bytes, 'turn, 'watch, 'w: 'a, 'd: 'w + 'bytes + 'turn, ID: Identity + 'd, A>(
        resident: writer::Resident<'a, 'w, 'd, ID, A>,
        recv: writer::Receive<'a, 'w, 'd, ID, A>,
        bytes: o3::mem::slot::Occupied<'bytes, dope_core::io::recv::Lease<'d>>,
        arm: bool,
        work: &mut Self::Work<'turn, 'd>,
        authority: &Self::Authority<'d>,
        app: pin::Pin<&mut A>,
        accept: pin::Pin<&mut Accept<'watch, 'd, ID>>,
        deadlines: &mut deadline::Schedule<'d, ID>,
        writes: &mut memory::Arena<'d, ID, A::Egress, A::EgressTag>,
        flights: &flight::Slots<'d, ID>,
        egress: &mut egress::Storage<
            'd,
            ID,
            writer::Payload<A::Egress>,
            A::EgressTag,
            { crate::network::listener::IOV_CAP },
            writer::Reserve<A::EgressMode>,
            conn::state::Control<'d, A::Egress, A::EgressTag>,
        >,
        runtime: &mut W::Runtime<'w, 'd, ID>,
        pending: &pending::Queue<'d, ID>,
        turn: schedule::Turn<'_, 'd>,
        driver: &mut driver::life::Lifecycle<'d, impl dope_core::io::Report>,
    ) where
        W: 'w + 'd,
        A: handler::Application<'w, 'd, ID, Wire = W, Input = Self>;

    fn replay<'a, 'watch, 'w: 'a, 'd: 'w, ID: Identity + 'd, A>(
        _resident: writer::Resident<'a, 'w, 'd, ID, A>,
        _recv: writer::Receive<'a, 'w, 'd, ID, A>,
        _authority: &Self::Authority<'d>,
        _app: pin::Pin<&mut A>,
        _accept: pin::Pin<&mut Accept<'watch, 'd, ID>>,
        _deadlines: &mut deadline::Schedule<'d, ID>,
        _writes: &mut memory::Arena<'d, ID, A::Egress, A::EgressTag>,
        _flights: &flight::Slots<'d, ID>,
        _egress: &mut egress::Storage<
            'd,
            ID,
            writer::Payload<A::Egress>,
            A::EgressTag,
            { crate::network::listener::IOV_CAP },
            writer::Reserve<A::EgressMode>,
            conn::state::Control<'d, A::Egress, A::EgressTag>,
        >,
        _runtime: &mut W::Runtime<'w, 'd, ID>,
        _pending: &pending::Queue<'d, ID>,
        _turn: schedule::Turn<'_, 'd>,
        _driver: &mut driver::life::Lifecycle<'d, impl dope_core::io::Report>,
    ) -> bool
    where
        W: 'w + 'd,
        A: handler::Application<'w, 'd, ID, Wire = W, Input = Self>,
    {
        false
    }
}

fn scoped_call<'call, 'w: 'call, 'd: 'w, ID: Identity + 'd, A>(
    chunk: &'call mut wire::receive::Chunk<'w, 'd, A::Wire, wire::receive::mode::Disabled>,
    authority: &'call o3::buffer::resident::Budget<'d>,
    mut app: pin::Pin<&mut A>,
    app_state: &mut A::Conn,
    scope: &mut conn::Ctx<'_, 'w, 'd, ID, A::Wire, A::Egress, A::EgressTag, A::EgressMode>,
    driver: &mut driver::Local<'d>,
) -> Result<Outcome, wire::receive::scoped::Pending<'call>>
where
    A: handler::Application<'w, 'd, ID>,
    A::Input: input::Mode<A::Wire, Kind = input::Scoped>,
{
    if scope.source.terminal.has_send() {
        scope.pending.wake();
    }
    if let Some(schedule) = scope.schedule.as_deref_mut() {
        schedule.progress(scope.source, driver.driver_ref().clock().now());
    }
    match wire::receive::scoped::Input::try_new(chunk, authority) {
        Ok(input) => A::receive::<
            <<<A::Wire as wire::Spec>::Receive as wire::receive::Policy<A::Wire>>::Batch<'_>
                as Iterator>::Item,
        >(app.as_mut(), app_state, scope.reborrow(), input, driver),
        Err(cause) => Ok(Outcome::Failed(crate::app::receive::Failure::Input(cause))),
    }
}
