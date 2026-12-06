use crate::{
    app::receive::{Batch, Mode, Owned, Scoped},
    network::{
        conn::{
            event::{self, ParkError},
            pool::recv::{delivery, input},
            slot::types,
        },
        listener::{
            self, handler,
            writer::{self, phase},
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
        route::Identity,
        schedule::{self, app},
    },
};
use o3::mem::{self, lease, slot};
use std::ops::ControlFlow;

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
        selected: listener::Selected<'a, 'w, 'd, ID, A>,
        bytes: slot::Occupied<'bytes, crate::Received<'d>>,
        arm: bool,
        work: &mut Self::Work<'turn, 'd>,
        call: &mut listener::Dispatch<'_, 'watch, 'w, 'd, ID, A>,
        egress: &mut listener::Egress<'w, 'd, ID, A>,
        driver: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
    ) where
        W: 'w + 'd,
        A: handler::Application<'w, 'd, ID, Wire = W, Input = Self>;

    fn replay<'a, 'watch, 'w: 'a, 'd: 'w, ID: Identity + 'd, A>(
        _selected: listener::Selected<'a, 'w, 'd, ID, A>,
        _call: &mut listener::Dispatch<'_, 'watch, 'w, 'd, ID, A>,
        _egress: &mut listener::Egress<'w, 'd, ID, A>,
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
        (mut resident, mut recv): listener::Selected<'a, 'w, 'd, ID, A>,
        bytes: slot::Occupied<'bytes, crate::Received<'d>>,
        arm: bool,
        _work: &mut Self::Work<'turn, 'd>,
        call: &mut listener::Dispatch<'_, 'watch, 'w, 'd, ID, A>,
        egress: &mut listener::Egress<'w, 'd, ID, A>,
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
            call.runtime,
        ) {
            Ok((chunk, ())) => chunk,
            Err(cause) => {
                let _ = writer::received::<ID, A>(resident, recv, Err(cause), call, egress, driver);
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
            let mut scope = call.writer.scope(source, output, key, queue);
            scope::progress(&mut scope, driver.context());
            let result = match scope::receive(
                &mut chunk,
                call.authority,
                call.app.as_mut(),
                &mut state.conn,
                &mut scope,
                driver.context(),
            ) {
                Ok(done) => {
                    drop(chunk);
                    Ok(done)
                }
                Err(_) => {
                    if let Some(vacant) = stored.vacant() {
                        vacant.insert(chunk);
                        break 'done (
                            ControlFlow::Continue(phase::pending(
                                call.app.as_mut(),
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
                call.app.as_mut(),
                &mut state.conn,
                scope,
                &egress.flights,
                driver.context(),
            )
        };
        let _ = writer::finish::<false, ID, A>(
            resident,
            recv,
            (step, ended),
            call,
            output,
            queue,
            driver,
        );
    }

    fn replay<'a, 'watch, 'w: 'a, 'd: 'w, ID: Identity + 'd, A>(
        (mut resident, mut recv): listener::Selected<'a, 'w, 'd, ID, A>,
        call: &mut listener::Dispatch<'_, 'watch, 'w, 'd, ID, A>,
        egress: &mut listener::Egress<'w, 'd, ID, A>,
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
        let mut scope = call.writer.scope(source, output, key, queue);
        scope::progress(&mut scope, driver.context());
        match scope::receive(
            chunk.get_mut(),
            call.authority,
            call.app.as_mut(),
            &mut state.conn,
            &mut scope,
            driver.context(),
        ) {
            Ok(done) => {
                chunk.clear();
                let (step, ended) = phase::received(
                    Ok(done),
                    call.app.as_mut(),
                    &mut state.conn,
                    scope,
                    &egress.flights,
                    driver.context(),
                );
                writer::finish::<true, ID, A>(
                    resident,
                    recv,
                    (step, ended),
                    call,
                    output,
                    queue,
                    driver,
                )
            }
            Err(_) => {
                let unheld = phase::pending(
                    call.app.as_mut(),
                    &mut state.conn,
                    scope,
                    &mut recv,
                    &egress.flights,
                    driver.context(),
                );
                writer::finish::<false, ID, A>(
                    resident,
                    recv,
                    (ControlFlow::Continue(unheld), false),
                    call,
                    output,
                    queue,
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
        (mut resident, mut recv): listener::Selected<'a, 'w, 'd, ID, A>,
        bytes: slot::Occupied<'bytes, crate::Received<'d>>,
        arm: bool,
        _work: &mut Self::Work<'turn, 'd>,
        call: &mut listener::Dispatch<'_, 'watch, 'w, 'd, ID, A>,
        egress: &mut listener::Egress<'w, 'd, ID, A>,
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
            call.runtime,
        ) {
            Ok((input, ())) => input,
            Err(cause) => {
                let _ = writer::received::<ID, A>(resident, recv, Err(cause), call, egress, driver);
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
            let mut scope = call.writer.scope(source, output, key, queue);
            scope::progress(&mut scope, driver.context());

            let done = A::receive::<
                <<<A::Wire as wire::Spec>::Receive as receive::Policy<A::Wire>>::Batch<'_>
                    as Iterator>::Item,
            >(call.app.as_mut(), &mut state.conn, scope.reborrow(), input, driver.context());
            phase::received(
                Ok(done),
                call.app.as_mut(),
                &mut state.conn,
                scope,
                &egress.flights,
                driver.context(),
            )
        };
        let _ = writer::finish::<false, ID, A>(
            resident,
            recv,
            (step, ended),
            call,
            output,
            queue,
            driver,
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
        (resident, recv): listener::Selected<'a, 'w, 'd, ID, A>,
        bytes: slot::Occupied<'bytes, crate::Received<'d>>,
        arm: bool,
        work: &mut Self::Work<'turn, 'd>,
        call: &mut listener::Dispatch<'_, 'watch, 'w, 'd, ID, A>,
        egress: &mut listener::Egress<'w, 'd, ID, A>,
        driver: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
    ) where
        W: 'w + 'd,
        A: handler::Application<'w, 'd, ID, Wire = W, Input = Self>,
    {
        let max =
            <<W::Receive as receive::Policy<W>>::Batch<'d> as receive::raw::Batch>::MAX_ITEMS.get();
        let used =
            batch::read::<ID, W, Self, A>((resident, recv), bytes, arm, call, egress, driver);
        // SAFETY: this root reserved the same fixed MAX and owns the exact batch count.
        unsafe { work.settle(max - used) };
    }
}
