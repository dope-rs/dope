use crate::{
    app::receive::{Batch, Mode, Owned, Scoped},
    network::{
        conn::{
            event::{self, ParkError},
            pool::{
                pending,
                recv::{delivery, input},
            },
            slot::types,
        },
        listener::{
            self, handler,
            runtime::accept::Accept,
            writer::{self, memory, phase, timers},
        },
        wire::{
            self,
            receive::{self, Policy, mode, reserve},
        },
    },
};
use dope_core::{
    dope_sys::io::reactor::event::Report,
    driver::{
        life,
        retained::flight,
        route::Identity,
        schedule::{self, app},
    },
};
use o3::mem::{self, lease, slot};
use std::{ops::ControlFlow, pin};

mod batch;
mod scope;

pub(in crate::network::listener) trait Budget<'turn, 'd: 'turn, W: wire::Spec + 'd>:
    Sized
{
    fn reserve(work: app::Work<'turn, 'd>, prior: bool) -> schedule::Capacity<Self>;
}

impl<'turn, 'd: 'turn, W: wire::Spec + 'd> Budget<'turn, 'd, W> for () {
    fn reserve(work: app::Work<'turn, 'd>, prior: bool) -> schedule::Capacity<Self> {
        if prior && work.permit().is_none() {
            schedule::Capacity::Exhausted
        } else {
            schedule::Capacity::Available(())
        }
    }
}

impl<'turn, 'd: 'turn, W: wire::Spec + 'd> Budget<'turn, 'd, W>
    for mem::raw::Shared<'turn, schedule::Domain<'d>, lease::Open>
{
    fn reserve(work: app::Work<'turn, 'd>, prior: bool) -> schedule::Capacity<Self> {
        let max = const {
            let max =
                <<W::Receive as receive::Policy<W>>::Batch<'d> as receive::raw::Batch>::MAX_ITEMS;
            assert!(max.get() <= 32);
            max
        };
        work.reserve(max, prior)
    }
}

pub(in crate::network::listener) trait Input<W: wire::Spec>:
    Mode<W>
{
    type Work<'turn, 'd: 'turn>: Budget<'turn, 'd, W>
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
        timers: &mut timers::Schedule<'d, ID>,
        writes: &mut memory::Arena<'d, ID, A::Egress, A::EgressTag>,
        flights: &flight::raw::Slots<'d, ID>,
        egress: &mut listener::Egress<'w, 'd, ID, A>,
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
        _timers: &mut timers::Schedule<'d, ID>,
        _writes: &mut memory::Arena<'d, ID, A::Egress, A::EgressTag>,
        _flights: &flight::raw::Slots<'d, ID>,
        _egress: &mut listener::Egress<'w, 'd, ID, A>,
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

impl<W: wire::Spec, const G: bool> Input<W> for Scoped<G> {
    type Work<'turn, 'd: 'turn>
        = ()
    where
        W: 'd;

    fn read<'a, 'bytes, 'turn, 'watch, 'w: 'a, 'd: 'w + 'bytes + 'turn, ID: Identity + 'd, A>(
        mut resident: listener::Resident<'a, 'w, 'd, ID, A>,
        mut recv: listener::Receive<'a, 'w, 'd, ID, A>,
        bytes: slot::Occupied<'bytes, crate::Received<'d>>,
        arm: bool,
        _work: &mut Self::Work<'turn, 'd>,
        auth: &Self::Authority<'d>,
        mut app: pin::Pin<&mut A>,
        accept: pin::Pin<&mut Accept<'watch, 'd, ID>>,
        timers: &mut timers::Schedule<'d, ID>,
        writes: &mut memory::Arena<'d, ID, A::Egress, A::EgressTag>,
        flights: &flight::raw::Slots<'d, ID>,
        egress: &mut listener::Egress<'w, 'd, ID, A>,
        runtime: &mut W::Runtime<'w, 'd, ID>,
        pending: &pending::Queue<'d, ID>,
        turn: schedule::Turn<'_, 'd>,
        driver: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
    ) where
        W: 'w + 'd,
        A: handler::Application<'w, 'd, ID, Wire = W, Input = Self>,
    {
        let mut chunk = match delivery::read_native::<ID, W, Self, mode::Disabled, ()>(
            &mut resident.get_mut().control,
            &mut recv,
            bytes,
            (),
            arm,
            runtime,
        ) {
            Ok((chunk, ())) => chunk,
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
        let (step, ended) = 'done: {
            let (conn, stored) = resident.split();
            let types::Entry {
                control: source,
                state,
            } = &mut **conn;
            let mut scope = scope::open::<ID, A>(
                source,
                output,
                timers,
                writes,
                flights,
                pending.bound(key),
                queue,
                turn.reborrow().app(),
                driver.context(),
            );
            let result = match scope::receive(
                &mut chunk,
                auth,
                app.as_mut(),
                &mut state.conn,
                &mut scope,
                driver.context(),
            ) {
                Ok(done) => {
                    drop(chunk);
                    Ok(done)
                }
                Err(wait) => {
                    drop(wait);
                    if let Some(vacant) = stored.vacant() {
                        vacant.insert(chunk);
                        break 'done (
                            ControlFlow::Continue(phase::pending(
                                app.as_mut(),
                                &mut state.conn,
                                scope,
                                &mut recv,
                                &egress.flights,
                                driver.context(),
                            )),
                            false,
                        );
                    }
                    drop(chunk);
                    Err(event::Disposition::Parked(event::ParkRecv::Failed(
                        ParkError::Occupied,
                    )))
                }
            };
            phase::received(
                result,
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

    fn replay<'a, 'watch, 'w: 'a, 'd: 'w, ID: Identity + 'd, A>(
        mut resident: listener::Resident<'a, 'w, 'd, ID, A>,
        mut recv: listener::Receive<'a, 'w, 'd, ID, A>,
        auth: &Self::Authority<'d>,
        mut app: pin::Pin<&mut A>,
        accept: pin::Pin<&mut Accept<'watch, 'd, ID>>,
        timers: &mut timers::Schedule<'d, ID>,
        writes: &mut memory::Arena<'d, ID, A::Egress, A::EgressTag>,
        flights: &flight::raw::Slots<'d, ID>,
        egress: &mut listener::Egress<'w, 'd, ID, A>,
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
        let mut scope = scope::open::<ID, A>(
            source,
            output,
            timers,
            writes,
            flights,
            pending.bound(key),
            queue,
            turn.reborrow().app(),
            driver.context(),
        );
        match scope::receive(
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
                writer::finish::<false, ID, A>(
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
                )
            }
        }
    }
}

impl<W: wire::Spec> Input<W> for Owned
where
    <W::Receive as receive::Policy<W>>::Credit: delivery::Ownership<
            W,
            <<<W as wire::Spec>::Receive as Policy<W>>::Reserve as reserve::Kind<W>>::Store<
                <Self as input::Mode<W>>::Storage,
            >,
        >,
{
    type Work<'turn, 'd: 'turn>
        = ()
    where
        W: 'd;

    fn read<'a, 'bytes, 'turn, 'watch, 'w: 'a, 'd: 'w + 'bytes + 'turn, ID: Identity + 'd, A>(
        mut resident: listener::Resident<'a, 'w, 'd, ID, A>,
        mut recv: listener::Receive<'a, 'w, 'd, ID, A>,
        bytes: slot::Occupied<'bytes, crate::Received<'d>>,
        arm: bool,
        _work: &mut Self::Work<'turn, 'd>,
        _auth: &Self::Authority<'d>,
        mut app: pin::Pin<&mut A>,
        accept: pin::Pin<&mut Accept<'watch, 'd, ID>>,
        timers: &mut timers::Schedule<'d, ID>,
        writes: &mut memory::Arena<'d, ID, A::Egress, A::EgressTag>,
        flights: &flight::raw::Slots<'d, ID>,
        egress: &mut listener::Egress<'w, 'd, ID, A>,
        runtime: &mut W::Runtime<'w, 'd, ID>,
        pending: &pending::Queue<'d, ID>,
        turn: schedule::Turn<'_, 'd>,
        driver: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
    ) where
        W: 'w + 'd,
        A: handler::Application<'w, 'd, ID, Wire = W, Input = Self>,
    {
        let input = match delivery::read_native::<
            ID,
            W,
            Self,
            <W::Receive as receive::Policy<W>>::Credit,
            (),
        >(
            &mut resident.get_mut().control,
            &mut recv,
            bytes,
            (),
            arm,
            runtime,
        ) {
            Ok((input, ())) => input,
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
            let mut scope = scope::open::<ID, A>(
                source,
                output,
                timers,
                writes,
                flights,
                pending.bound(key),
                queue,
                turn.reborrow().app(),
                driver.context(),
            );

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

    fn read<'a, 'bytes, 'turn, 'watch, 'w: 'a, 'd: 'w + 'bytes + 'turn, ID: Identity + 'd, A>(
        resident: listener::Resident<'a, 'w, 'd, ID, A>,
        recv: listener::Receive<'a, 'w, 'd, ID, A>,
        bytes: slot::Occupied<'bytes, crate::Received<'d>>,
        arm: bool,
        work: &mut Self::Work<'turn, 'd>,
        _auth: &Self::Authority<'d>,
        app: pin::Pin<&mut A>,
        accept: pin::Pin<&mut Accept<'watch, 'd, ID>>,
        timers: &mut timers::Schedule<'d, ID>,
        writes: &mut memory::Arena<'d, ID, A::Egress, A::EgressTag>,
        flights: &flight::raw::Slots<'d, ID>,
        egress: &mut listener::Egress<'w, 'd, ID, A>,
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
        let used = batch::read::<ID, W, Self, A>(
            resident, recv, bytes, arm, app, accept, timers, writes, flights, egress, runtime,
            pending, turn, driver,
        );
        // SAFETY: this root reserved the same fixed MAX and owns the exact batch count.
        unsafe { work.settle(max - used) };
    }
}
