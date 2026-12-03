use crate::app::receive::{Batch, Failure, Mode, Owned, Resources, Scoped};
use dope_core::dope_sys::io::reactor::event::{Entry, Item, Report, kind};
use std::{ops::ControlFlow, pin};

use dope_core::driver::{
    self, life,
    retained::flight,
    route::Identity,
    schedule::{self, app},
};
use o3::{
    buffer::resident,
    mem::{self, lease, slot},
};

use crate::{
    app::receive::Outcome,
    network::{
        conn::{
            egress,
            event::{self, ParkError},
            pool::{
                pending,
                recv::{controls, delivery, input, storage::queue::Ops as _},
            },
            slot::types,
        },
        listener::{
            self, conn,
            conn::state,
            handler,
            runtime::accept::Accept,
            writer::{self, deadline, memory, phase},
        },
        wire::{
            self,
            receive::{self, discard, mode, reserve, scoped},
            terminal,
        },
    },
};

use reserve::Kind as _;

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
    resident: listener::Resident<'a, 'w, 'd, ID, A>,
    mut recv: listener::Receive<'a, 'w, 'd, ID, A>,
    bytes: slot::Occupied<'bytes, crate::Received<'d>>,
    arm: bool,
    work: &mut <A::Input as Input<A::Wire>>::Work<'turn, 'd>,
    auth: &<A::Input as Resources>::Authority<'d>,
    app: pin::Pin<&mut A>,
    accept: pin::Pin<&mut Accept<'watch, 'd, ID>>,
    timers: &mut deadline::Schedule<'d, ID>,
    writes: &mut memory::Arena<'d, ID, A::Egress, A::EgressTag>,
    flights: &flight::raw::Slots<'d, ID>,
    egress: &mut egress::Storage<
        'd,
        ID,
        listener::Payload<A::Egress>,
        A::EgressTag,
        { listener::IOV_CAP },
        listener::Reserve<A::EgressMode>,
        state::Control<'d, A::Egress, A::EgressTag>,
    >,
    runtime: &mut <A::Wire as wire::Spec>::Runtime<'w, 'd, ID>,
    pending: &pending::Queue<'d, ID>,
    turn: schedule::Turn<'_, 'd>,
    driver: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
) where
    A: handler::Application<'w, 'd, ID>,
    A::Input: Input<A::Wire>,
{
    let source = &resident.get().control;
    let paused = source.engine.recv.is_paused();
    let cancel = source.engine.recv.has_cancel();
    let parked;
    if let ControlFlow::Break(place) = recv.storage.park::<false>(paused, FRESH) {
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
            resident, recv, bytes, arm, work, auth, app, accept, timers, writes, flights, egress,
            runtime, pending, turn, driver,
        );
        return;
    }
    let _ = writer::received::<ID, A>(
        resident,
        recv,
        Err(event::Disposition::Parked(parked)),
        app,
        accept,
        timers,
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
    mut resident: listener::Resident<'a, 'w, 'd, ID, A>,
    mut recv: listener::Receive<'a, 'w, 'd, ID, A>,
    value: slot::Occupied<'event, Entry<flight::Complete<'d>, kind::Recv, Item<T>>>,
    app: pin::Pin<&mut A>,
    accept: pin::Pin<&mut Accept<'watch, 'd, ID>>,
    timers: &mut deadline::Schedule<'d, ID>,
    writes: &mut memory::Arena<'d, ID, A::Egress, A::EgressTag>,
    flights: &flight::raw::Slots<'d, ID>,
    egress: &mut egress::Storage<
        'd,
        ID,
        listener::Payload<A::Egress>,
        A::EgressTag,
        { listener::IOV_CAP },
        listener::Reserve<A::EgressMode>,
        state::Control<'d, A::Egress, A::EgressTag>,
    >,
    runtime: &mut <A::Wire as wire::Spec>::Runtime<'w, 'd, ID>,
    pending: &pending::Queue<'d, ID>,
    turn: schedule::Turn<'_, 'd>,
    driver: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
) where
    A: handler::Application<'w, 'd, ID>,
    T: controls::Control<'d, EOF>,
{
    let Some(next) = controls::control::<FRESH, EOF, ID, A::Wire, A::Input, (), T>(
        &mut resident.get_mut().control,
        &mut recv,
        pending,
        value,
        driver,
    ) else {
        return;
    };
    let _ = writer::received::<ID, A>(
        resident,
        recv,
        Err(next),
        app,
        accept,
        timers,
        writes,
        flights,
        egress,
        runtime,
        pending,
        turn,
        driver,
    );
}

impl<W: wire::Spec, const G: bool> Input<W> for Scoped<G> {
    type Work<'turn, 'd: 'turn>
        = ()
    where
        W: 'd;

    fn reserve<'turn, 'd: 'turn>(
        work: app::Work<'turn, 'd>,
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

    fn read<'a, 'bytes, 'turn, 'watch, 'w: 'a, 'd: 'w + 'bytes + 'turn, ID: Identity + 'd, A>(
        mut resident: listener::Resident<'a, 'w, 'd, ID, A>,
        mut recv: listener::Receive<'a, 'w, 'd, ID, A>,
        bytes: slot::Occupied<'bytes, crate::Received<'d>>,
        arm: bool,
        _work: &mut Self::Work<'turn, 'd>,
        auth: &Self::Authority<'d>,
        mut app: pin::Pin<&mut A>,
        accept: pin::Pin<&mut Accept<'watch, 'd, ID>>,
        timers: &mut deadline::Schedule<'d, ID>,
        writes: &mut memory::Arena<'d, ID, A::Egress, A::EgressTag>,
        flights: &flight::raw::Slots<'d, ID>,
        egress: &mut egress::Storage<
            'd,
            ID,
            listener::Payload<A::Egress>,
            A::EgressTag,
            { listener::IOV_CAP },
            listener::Reserve<A::EgressMode>,
            state::Control<'d, A::Egress, A::EgressTag>,
        >,
        runtime: &mut W::Runtime<'w, 'd, ID>,
        pending: &pending::Queue<'d, ID>,
        turn: schedule::Turn<'_, 'd>,
        driver: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
    ) where
        W: 'w + 'd,
        A: handler::Application<'w, 'd, ID, Wire = W, Input = Self>,
    {
        let mut chunk = match delivery::read_native::<ID, W, Self, mode::Disabled>(
            &mut resident.get_mut().control,
            &mut recv,
            bytes,
            arm,
            runtime,
        ) {
            Ok(chunk) => chunk,
            Err(cause) => {
                let _ = writer::received::<ID, A>(
                    resident,
                    recv,
                    Err(cause),
                    app,
                    accept,
                    timers,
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
        let (step, ended) = {
            let (conn, stored) = resident.split();
            let types::Entry {
                control: source,
                state,
            } = &mut **conn;
            let mut scope = conn::Ctx {
                schedule: source.io().has_owner().then_some(&mut *timers),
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
                auth,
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
        let _ = writer::finish::<false, ID, A>(
            resident, recv, step, ended, app, accept, timers, writes, flights, output, queue,
            runtime, pending, turn, driver,
        );
    }

    fn replay<'a, 'watch, 'w: 'a, 'd: 'w, ID: Identity + 'd, A>(
        mut resident: listener::Resident<'a, 'w, 'd, ID, A>,
        mut recv: listener::Receive<'a, 'w, 'd, ID, A>,
        auth: &Self::Authority<'d>,
        mut app: pin::Pin<&mut A>,
        accept: pin::Pin<&mut Accept<'watch, 'd, ID>>,
        timers: &mut deadline::Schedule<'d, ID>,
        writes: &mut memory::Arena<'d, ID, A::Egress, A::EgressTag>,
        flights: &flight::raw::Slots<'d, ID>,
        egress: &mut egress::Storage<
            'd,
            ID,
            listener::Payload<A::Egress>,
            A::EgressTag,
            { listener::IOV_CAP },
            listener::Reserve<A::EgressMode>,
            state::Control<'d, A::Egress, A::EgressTag>,
        >,
        runtime: &mut W::Runtime<'w, 'd, ID>,
        pending: &pending::Queue<'d, ID>,
        turn: schedule::Turn<'_, 'd>,
        driver: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
    ) -> ControlFlow<()>
    where
        W: 'w + 'd,
        A: handler::Application<'w, 'd, ID, Wire = W, Input = Self>,
    {
        let key = recv.rearm.key();
        let (output, queue) = egress.lanes.bind_mut(key);
        let (conn, stored) = resident.split();
        let Some(mut chunk) = stored.occupied() else {
            return ControlFlow::Break(());
        };
        let types::Entry {
            control: source,
            state,
        } = &mut **conn;
        let mut scope = conn::Ctx {
            schedule: source.io().has_owner().then_some(&mut *timers),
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
            auth,
            app.as_mut(),
            &mut state.conn,
            &mut scope,
            driver.context(),
        ) {
            Ok(done) => {
                chunk.clear();
                let (step, ended) = phase::received(
                    Ok(done),
                    app.as_mut(),
                    &mut state.conn,
                    scope,
                    &egress.flights,
                    driver.context(),
                );
                writer::finish::<true, ID, A>(
                    resident, recv, step, ended, app, accept, timers, writes, flights, output,
                    queue, runtime, pending, turn, driver,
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
                let _ = writer::finish::<false, ID, A>(
                    resident,
                    recv,
                    ControlFlow::Continue(unheld),
                    false,
                    app,
                    accept,
                    timers,
                    writes,
                    flights,
                    output,
                    queue,
                    runtime,
                    pending,
                    turn,
                    driver,
                );
                ControlFlow::Break(())
            }
        }
    }
}

impl<W: wire::Spec> Input<W> for Owned
where
    <W::Receive as receive::Policy<W>>::Credit: delivery::Ownership<W, input::Ingress<W, Self>>,
{
    type Work<'turn, 'd: 'turn>
        = ()
    where
        W: 'd;

    fn reserve<'turn, 'd: 'turn>(
        work: app::Work<'turn, 'd>,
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

    fn read<'a, 'bytes, 'turn, 'watch, 'w: 'a, 'd: 'w + 'bytes + 'turn, ID: Identity + 'd, A>(
        mut resident: listener::Resident<'a, 'w, 'd, ID, A>,
        mut recv: listener::Receive<'a, 'w, 'd, ID, A>,
        bytes: slot::Occupied<'bytes, crate::Received<'d>>,
        arm: bool,
        _work: &mut Self::Work<'turn, 'd>,
        _auth: &Self::Authority<'d>,
        mut app: pin::Pin<&mut A>,
        accept: pin::Pin<&mut Accept<'watch, 'd, ID>>,
        timers: &mut deadline::Schedule<'d, ID>,
        writes: &mut memory::Arena<'d, ID, A::Egress, A::EgressTag>,
        flights: &flight::raw::Slots<'d, ID>,
        egress: &mut egress::Storage<
            'd,
            ID,
            listener::Payload<A::Egress>,
            A::EgressTag,
            { listener::IOV_CAP },
            listener::Reserve<A::EgressMode>,
            state::Control<'d, A::Egress, A::EgressTag>,
        >,
        runtime: &mut W::Runtime<'w, 'd, ID>,
        pending: &pending::Queue<'d, ID>,
        turn: schedule::Turn<'_, 'd>,
        driver: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
    ) where
        W: 'w + 'd,
        A: handler::Application<'w, 'd, ID, Wire = W, Input = Self>,
    {
        let input =
            match delivery::read_native::<ID, W, Self, <W::Receive as receive::Policy<W>>::Credit>(
                &mut resident.get_mut().control,
                &mut recv,
                bytes,
                arm,
                runtime,
            ) {
                Ok(input) => input,
                Err(cause) => {
                    let _ = writer::received::<ID, A>(
                        resident,
                        recv,
                        Err(cause),
                        app,
                        accept,
                        timers,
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
        let (step, ended) = {
            let conn = resident.get_mut();
            let types::Entry {
                control: source,
                state,
            } = &mut **conn;
            let mut scope = conn::Ctx {
                schedule: source.io().has_owner().then_some(&mut *timers),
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
                <<<A::Wire as wire::Spec>::Receive as receive::Policy<A::Wire>>::Batch<'_>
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
        let _ = writer::finish::<false, ID, A>(
            resident, recv, step, ended, app, accept, timers, writes, flights, output, queue,
            runtime, pending, turn, driver,
        );
    }
}

impl<W, I> Input<W> for I
where
    W: wire::Spec,
    I: Batch + Mode<W> + input::Mode<W, Kind = input::Borrowed>,
{
    type Work<'turn, 'd: 'turn>
        = mem::raw::Shared<'turn, schedule::Domain<'d>, lease::Open>
    where
        W: 'd;

    fn reserve<'turn, 'd: 'turn>(
        work: app::Work<'turn, 'd>,
        prior: bool,
    ) -> schedule::Capacity<Self::Work<'turn, 'd>>
    where
        W: 'd,
    {
        let max = const {
            let max =
                <<W::Receive as receive::Policy<W>>::Batch<'d> as receive::raw::Batch>::MAX_ITEMS;
            assert!(max.get() <= 32);
            max
        };
        work.reserve(max, prior)
    }

    fn read<'a, 'bytes, 'turn, 'watch, 'w: 'a, 'd: 'w + 'bytes + 'turn, ID: Identity + 'd, A>(
        mut resident: listener::Resident<'a, 'w, 'd, ID, A>,
        mut recv: listener::Receive<'a, 'w, 'd, ID, A>,
        mut bytes: slot::Occupied<'bytes, crate::Received<'d>>,
        mut arm: bool,
        work: &mut Self::Work<'turn, 'd>,
        _auth: &Self::Authority<'d>,
        mut app: pin::Pin<&mut A>,
        accept: pin::Pin<&mut Accept<'watch, 'd, ID>>,
        timers: &mut deadline::Schedule<'d, ID>,
        writes: &mut memory::Arena<'d, ID, A::Egress, A::EgressTag>,
        flights: &flight::raw::Slots<'d, ID>,
        egress: &mut egress::Storage<
            'd,
            ID,
            listener::Payload<A::Egress>,
            A::EgressTag,
            { listener::IOV_CAP },
            listener::Reserve<A::EgressMode>,
            state::Control<'d, A::Egress, A::EgressTag>,
        >,
        runtime: &mut W::Runtime<'w, 'd, ID>,
        pending: &pending::Queue<'d, ID>,
        turn: schedule::Turn<'_, 'd>,
        driver: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
    ) where
        W: 'w + 'd,
        A: handler::Application<'w, 'd, ID, Wire = W, Input = Self>,
    {
        let max =
            <<W::Receive as receive::Policy<W>>::Batch<'d> as receive::raw::Batch>::MAX_ITEMS.get();
        let unused = 'read: {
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
                    if arm {
                        recv.rearm.queue();
                    }
                    let done = Err(event::Disposition::Control(event::ControlRecv::Discarded {
                        finished: false,
                    }));
                    let _ = writer::received::<ID, A>(
                        resident, recv, done, app, accept, timers, writes, flights, egress,
                        runtime, pending, turn, driver,
                    );
                    break 'read max - 1;
                }
            };
            let loan = 'ready: {
                let cause = 'failed: {
                    let block = 'blocked: {
                        let send = if control.engine.active.get().is_some() {
                            None
                        } else {
                            Some(&mut control.send)
                        };
                        let reserved =
                            receive::Reserve::<W>::reserve::<ID>(&mut control.wire, send, runtime);
                        match reserved {
                            reserve::Outcome::Ready(loan) => break 'ready loan,
                            reserve::Outcome::Blocked(block) => break 'blocked block,
                            reserve::Outcome::Failed(cause) => break 'failed cause,
                        }
                    };
                    drop(end);
                    let parked = receive::Reserve::<W>::wait::<ID, (), Self::Storage>(
                        block,
                        &mut recv.storage,
                        &mut recv.rearm,
                        &mut control.engine,
                        event::Data::new(bytes.into_inner(), ()),
                    );
                    let done = Err(event::Disposition::Parked(parked));
                    let _ = writer::received::<ID, A>(
                        resident, recv, done, app, accept, timers, writes, flights, egress,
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
                let _ = writer::received::<ID, A>(
                    resident, recv, done, app, accept, timers, writes, flights, egress, runtime,
                    pending, turn, driver,
                );
                break 'read max - 1;
            };
            let cause = 'consume: {
                let native = bytes.get_mut();
                let (rest, finished) =
                    <<W::Receive as receive::Policy<W>>::Discard as discard::Policy>::consume(
                        &mut control.engine.discard,
                        native,
                    );
                if rest.is_zero() {
                    drop(loan);
                    drop(end);
                    if arm {
                        recv.rearm.queue();
                    }
                    break 'consume event::Disposition::Control(event::ControlRecv::Discarded {
                        finished,
                    });
                }
                let mut input =
                    <W::Receive as receive::Policy<W>>::process::<ID>(loan, native.as_mut(), end);
                let count = ExactSizeIterator::len(&input);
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
                let (step, ended) = {
                    let conn = resident.get_mut();
                    let types::Entry {
                        control: source,
                        state,
                    } = &mut **conn;
                    let mut scope = conn::Ctx {
                        schedule: source.io().has_owner().then_some(&mut *timers),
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
                let _ = writer::finish::<false, ID, A>(
                    resident, recv, step, ended, app, accept, timers, writes, flights, output,
                    queue, runtime, pending, turn, driver,
                );
                drop(bytes);
                break 'read max - count.max(1);
            };
            let _ = writer::received::<ID, A>(
                resident,
                recv,
                Err(cause),
                app,
                accept,
                timers,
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

pub(in crate::network::listener) trait Input<W: wire::Spec>:
    Mode<W>
{
    type Work<'turn, 'd: 'turn>
    where
        W: 'd;

    fn reserve<'turn, 'd: 'turn>(
        work: app::Work<'turn, 'd>,
        prior: bool,
    ) -> schedule::Capacity<Self::Work<'turn, 'd>>
    where
        W: 'd;

    fn read<'a, 'bytes, 'turn, 'watch, 'w: 'a, 'd: 'w + 'bytes + 'turn, ID: Identity + 'd, A>(
        resident: listener::Resident<'a, 'w, 'd, ID, A>,
        recv: listener::Receive<'a, 'w, 'd, ID, A>,
        bytes: slot::Occupied<'bytes, crate::Received<'d>>,
        arm: bool,
        work: &mut Self::Work<'turn, 'd>,
        auth: &Self::Authority<'d>,
        app: pin::Pin<&mut A>,
        accept: pin::Pin<&mut Accept<'watch, 'd, ID>>,
        timers: &mut deadline::Schedule<'d, ID>,
        writes: &mut memory::Arena<'d, ID, A::Egress, A::EgressTag>,
        flights: &flight::raw::Slots<'d, ID>,
        egress: &mut egress::Storage<
            'd,
            ID,
            listener::Payload<A::Egress>,
            A::EgressTag,
            { listener::IOV_CAP },
            listener::Reserve<A::EgressMode>,
            state::Control<'d, A::Egress, A::EgressTag>,
        >,
        runtime: &mut W::Runtime<'w, 'd, ID>,
        pending: &pending::Queue<'d, ID>,
        turn: schedule::Turn<'_, 'd>,
        driver: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
    ) where
        W: 'w + 'd,
        A: handler::Application<'w, 'd, ID, Wire = W, Input = Self>;

    fn replay<'a, 'watch, 'w: 'a, 'd: 'w, ID: Identity + 'd, A>(
        _slot: listener::Resident<'a, 'w, 'd, ID, A>,
        _recv: listener::Receive<'a, 'w, 'd, ID, A>,
        _auth: &Self::Authority<'d>,
        _app: pin::Pin<&mut A>,
        _accept: pin::Pin<&mut Accept<'watch, 'd, ID>>,
        _timers: &mut deadline::Schedule<'d, ID>,
        _writes: &mut memory::Arena<'d, ID, A::Egress, A::EgressTag>,
        _flights: &flight::raw::Slots<'d, ID>,
        _egress: &mut egress::Storage<
            'd,
            ID,
            listener::Payload<A::Egress>,
            A::EgressTag,
            { listener::IOV_CAP },
            listener::Reserve<A::EgressMode>,
            state::Control<'d, A::Egress, A::EgressTag>,
        >,
        _runtime: &mut W::Runtime<'w, 'd, ID>,
        _pending: &pending::Queue<'d, ID>,
        _turn: schedule::Turn<'_, 'd>,
        _driver: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
    ) -> ControlFlow<()>
    where
        W: 'w + 'd,
        A: handler::Application<'w, 'd, ID, Wire = W, Input = Self>,
    {
        ControlFlow::Break(())
    }
}

fn scoped_call<'call, 'w: 'call, 'd: 'w, ID: Identity + 'd, A>(
    chunk: &'call mut receive::Chunk<'w, 'd, A::Wire, mode::Disabled>,
    auth: &'call resident::Budget<'d>,
    mut app: pin::Pin<&mut A>,
    state: &mut A::Conn,
    scope: &mut conn::Ctx<'_, 'w, 'd, ID, A::Wire, A::Egress, A::EgressTag, A::EgressMode>,
    driver: &mut driver::Local<'d>,
) -> Result<Outcome, scoped::Pending<'call>>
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
    match scoped::Input::try_new(chunk, auth) {
        Ok(input) => A::receive::<
            <<<A::Wire as wire::Spec>::Receive as receive::Policy<A::Wire>>::Batch<'_>
                as Iterator>::Item,
        >(app.as_mut(), state, scope.reborrow(), input, driver),
        Err(cause) => Ok(Outcome::Failed(Failure::Input(cause))),
    }
}
