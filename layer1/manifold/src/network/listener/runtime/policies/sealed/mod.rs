use crate::network::listener::sealed::settle;
use crate::{
    app::receive::{Borrowed, Delivery, Mode, Outcome, Policy, Retained, Scoped},
    network::{
        Tail,
        conn::{
            event::{self, ParkError},
            pool::recv::{delivery, input, storage::tail},
        },
        listener::{
            self, handler,
            runtime::policies::Budget,
            writer::{self, phase},
        },
        wire::{
            self,
            receive::{self, Policy as _, mode, reserve},
        },
    },
};
use dope_core::{
    dope_sys::io::reactor::event::Report,
    driver::{self, life, route::Identity, schedule},
};
use o3::buffer::storage::provided;
use o3::mem::{
    self, Lease,
    quota::{Ledger, Return},
    slot,
};
use std::{mem::MaybeUninit, ops::ControlFlow, pin::Pin};
use tail::Store;

mod scope;

pub(in crate::network::listener) trait Input<W: wire::Spec>:
    Mode<W>
{
    type Work<'turn, 'd: 'turn>: Budget<'turn, 'd, W>
    where
        W: 'd;
    type Feed<'f, 'w: 'f, 'd: 'w, ID: Identity + 'd>
    where
        W: 'd;

    fn feed<'a, 'f, 'w: 'a + 'f, 'd: 'w, ID: Identity + 'd, A>(
        input: Self::Feed<'f, 'w, 'd, ID>,
        stash: <Tail<'w, 'd, ID, W, Self> as Store>::Stash<'a>,
        auth: &Self::Authority<'d, ID::Path>,
        app: Pin<&mut A>,
        conn: &mut A::Conn,
        scope: &mut listener::Context<'_, 'w, 'd, ID, A>,
        driver: &mut driver::Local<'d>,
    ) -> ControlFlow<(), Result<Outcome, event::Disposition>>
    where
        W: 'd,
        A: handler::Application<'w, 'd, ID, Wire = W, Input = Self>,
        Tail<'w, 'd, ID, W, Self>: 'a;

    fn deliver<'a, 'f, 'watch, 'w: 'a + 'f, 'd: 'w, ID: Identity + 'd, A>(
        (mut resident, mut recv): listener::Selected<'a, 'w, 'd, ID, A>,
        input: Result<Self::Feed<'f, 'w, 'd, ID>, event::Disposition>,
        call: &mut listener::Dispatch<
            '_,
            'watch,
            'w,
            'd,
            impl listener::Spec<'w, 'd, Id = ID, App = A>,
        >,
        egress: &mut listener::Egress<'w, 'd, ID, A>,
        driver: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
    ) where
        W: 'd,
        A: handler::Application<'w, 'd, ID, Wire = W, Input = Self>,
    {
        let input = match input {
            Ok(input) => input,
            Err(cause) => {
                let _ = writer::received::<ID, A>(resident, recv, Err(cause), call, egress, driver);
                return;
            }
        };
        let key = recv.rearm.key();
        let (output, queue) = egress.lanes.bind_mut(key);
        let (conn, stash) = Store::split(&mut resident);
        let (source, (app_conn, _)) = conn;
        let mut scope = call.writer.scope(source, output, key, queue);
        let core = driver.context();
        scope.progress(core);
        let result = match Self::feed::<ID, A>(
            input,
            stash,
            call.authority,
            call.app.as_mut(),
            app_conn,
            &mut scope,
            core,
        ) {
            ControlFlow::Continue(done) => phase::received(
                done,
                call.app.as_mut(),
                app_conn,
                scope,
                &egress.flights,
                core,
            ),
            ControlFlow::Break(()) => (
                ControlFlow::Continue(phase::pending(
                    call.app.as_mut(),
                    app_conn,
                    scope,
                    &mut recv,
                    &egress.flights,
                    core,
                )),
                false,
            ),
        };
        let _ = settle::<false, ID, A>(resident, recv, result, call, output, queue, driver);
    }

    fn read<'a, 'bytes, 'turn, 'watch, 'w: 'a, 'd: 'w + 'bytes + 'turn, ID: Identity + 'd, A>(
        selected: listener::Selected<'a, 'w, 'd, ID, A>,
        bytes: slot::Occupied<'bytes, crate::Received<'d>>,
        arm: bool,
        work: &mut Self::Work<'turn, 'd>,
        call: &mut listener::Dispatch<
            '_,
            'watch,
            'w,
            'd,
            impl listener::Spec<'w, 'd, Id = ID, App = A>,
        >,
        egress: &mut listener::Egress<'w, 'd, ID, A>,
        driver: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
    ) where
        W: 'w + 'd,
        A: handler::Application<'w, 'd, ID, Wire = W, Input = Self>;

    fn replay<'a, 'watch, 'w: 'a, 'd: 'w, ID: Identity + 'd, A>(
        _: listener::Selected<'a, 'w, 'd, ID, A>,
        _call: &mut listener::Dispatch<
            '_,
            'watch,
            'w,
            'd,
            impl listener::Spec<'w, 'd, Id = ID, App = A>,
        >,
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

impl<W: wire::Spec, const G: bool> Input<W> for Delivery<Scoped, G, G> {
    type Feed<'f, 'w: 'f, 'd: 'w, ID: Identity + 'd>
        =
        slot::Occupied<'f, receive::Chunk<'w, 'd, W, provided::raw::Paid<ID::Path>, mode::Disabled>>
    where
        W: 'd;

    fn feed<'a, 'f, 'w: 'a + 'f, 'd: 'w, ID: Identity + 'd, A>(
        mut chunk: Self::Feed<'f, 'w, 'd, ID>,
        stored: <Tail<'w, 'd, ID, W, Self> as Store>::Stash<'a>,
        auth: &Self::Authority<'d, ID::Path>,
        app: Pin<&mut A>,
        conn: &mut A::Conn,
        scope: &mut listener::Context<'_, 'w, 'd, ID, A>,
        driver: &mut driver::Local<'d>,
    ) -> ControlFlow<(), Result<Outcome, event::Disposition>>
    where
        W: 'd,
        A: handler::Application<'w, 'd, ID, Wire = W, Input = Self>,
        Tail<'w, 'd, ID, W, Self>: 'a,
    {
        match scope::receive(chunk.get_mut(), auth, app, conn, scope, driver) {
            Ok(done) => ControlFlow::Continue(Ok(done)),
            Err(_) => {
                if let Some(vacant) = stored.vacant() {
                    vacant.insert(chunk.into_inner());
                    ControlFlow::Break(())
                } else {
                    ControlFlow::Continue(Err(event::Disposition::Parked(event::ParkRecv::Failed(
                        ParkError::Occupied,
                    ))))
                }
            }
        }
    }
    type Work<'turn, 'd: 'turn>
        = ()
    where
        W: 'd;

    fn read<'a, 'bytes, 'turn, 'watch, 'w: 'a, 'd: 'w + 'bytes + 'turn, ID: Identity + 'd, A>(
        (mut resident, mut recv): listener::Selected<'a, 'w, 'd, ID, A>,
        bytes: slot::Occupied<'bytes, crate::Received<'d>>,
        arm: bool,
        _work: &mut Self::Work<'turn, 'd>,
        call: &mut listener::Dispatch<
            '_,
            'watch,
            'w,
            'd,
            impl listener::Spec<'w, 'd, Id = ID, App = A>,
        >,
        egress: &mut listener::Egress<'w, 'd, ID, A>,
        driver: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
    ) where
        W: 'w + 'd,
        A: handler::Application<'w, 'd, ID, Wire = W, Input = Self>,
    {
        let mut output = MaybeUninit::uninit();
        let input = delivery::read_native::<
            ID,
            W,
            Self,
            provided::raw::Paid<ID::Path>,
            mode::Disabled,
            (),
        >(
            &mut resident.get_mut().0,
            &mut recv,
            bytes,
            (),
            arm,
            call.runtime,
            slot::Vacant::new(&mut output),
        )
        .map(|(chunk, ())| chunk);
        Self::deliver::<ID, A>((resident, recv), input, call, egress, driver);
    }

    fn replay<'a, 'watch, 'w: 'a, 'd: 'w, ID: Identity + 'd, A>(
        (mut resident, mut recv): listener::Selected<'a, 'w, 'd, ID, A>,
        call: &mut listener::Dispatch<
            '_,
            'watch,
            'w,
            'd,
            impl listener::Spec<'w, 'd, Id = ID, App = A>,
        >,
        egress: &mut listener::Egress<'w, 'd, ID, A>,
        driver: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
    ) -> ControlFlow<()>
    where
        W: 'w + 'd,
        A: handler::Application<'w, 'd, ID, Wire = W, Input = Self>,
    {
        let key = recv.rearm.key();
        let (output, queue) = egress.lanes.bind_mut(key);
        let (conn, stored) = Store::split(&mut resident);
        let Some(mut chunk) = stored.occupied() else {
            return ControlFlow::Break(());
        };
        let (source, (app_conn, _)) = conn;
        let mut scope = call.writer.scope(source, output, key, queue);
        scope.progress(driver.context());
        match scope::receive(
            chunk.get_mut(),
            call.authority,
            call.app.as_mut(),
            app_conn,
            &mut scope,
            driver.context(),
        ) {
            Ok(done) => {
                chunk.clear();
                let (step, ended) = phase::received(
                    Ok(done),
                    call.app.as_mut(),
                    app_conn,
                    scope,
                    &egress.flights,
                    driver.context(),
                );
                settle::<true, ID, A>(resident, recv, (step, ended), call, output, queue, driver)
            }
            Err(_) => {
                let unheld = phase::pending(
                    call.app.as_mut(),
                    app_conn,
                    scope,
                    &mut recv,
                    &egress.flights,
                    driver.context(),
                );
                settle::<false, ID, A>(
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

impl<W: wire::Spec> Input<W> for Delivery<Retained, false, false>
where
    <W::Receive as receive::Policy<W>>::Credit: delivery::Ownership<
            W,
            <<<W as wire::Spec>::Receive as receive::Policy<W>>::Reserve as reserve::Kind<W>>::Store<
                <Self as input::Mode<W>>::Storage,
            >,
        >,
{
    type Feed<'f, 'w: 'f, 'd: 'w, ID: Identity + 'd>
        = slot::Occupied<'f, receive::Chunk<'w, 'd, W, provided::raw::Open>>
    where
        W: 'd;

    fn feed<'a, 'f, 'w: 'a + 'f, 'd: 'w, ID: Identity + 'd, A>(
        input: Self::Feed<'f, 'w, 'd, ID>,
        _: <Tail<'w, 'd, ID, W, Self> as Store>::Stash<'a>,
        _: &Self::Authority<'d, ID::Path>,
        app: Pin<&mut A>,
        conn: &mut A::Conn,
        scope: &mut listener::Context<'_, 'w, 'd, ID, A>,
        driver: &mut driver::Local<'d>,
    ) -> ControlFlow<(), Result<Outcome, event::Disposition>>
    where
        W: 'd,
        A: handler::Application<'w, 'd, ID, Wire = W, Input = Self>,
        Tail<'w, 'd, ID, W, Self>: 'a,
    {
        let done = A::receive::<<<W::Receive as receive::Policy<W>>::Batch<'_> as Iterator>::Item>(
            app,
            conn,
            scope.reborrow(),
            input.into_inner(),
            driver,
        );
        ControlFlow::Continue(Ok(done))
    }

    type Work<'turn, 'd: 'turn>
        = ()
    where
        W: 'd;

    fn read<'a, 'bytes, 'turn, 'watch, 'w: 'a, 'd: 'w + 'bytes + 'turn, ID: Identity + 'd, A>(
        (mut resident, mut recv): listener::Selected<'a, 'w, 'd, ID, A>,
        bytes: slot::Occupied<'bytes, crate::Received<'d>>,
        arm: bool,
        _work: &mut Self::Work<'turn, 'd>,
        call: &mut listener::Dispatch<'_, 'watch, 'w, 'd, impl listener::Spec<'w,'d, Id=ID,App=A>>,
        egress: &mut listener::Egress<'w, 'd, ID, A>,
        driver: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
    ) where
        W: 'w + 'd,
        A: handler::Application<'w, 'd, ID, Wire = W, Input = Self>,
    {
        let mut output = MaybeUninit::uninit();
        let input = delivery::read_native::<
            ID,
            W,
            Self,
            provided::raw::Open,
            <W::Receive as receive::Policy<W>>::Credit,
            (),
        >(
            &mut resident.get_mut().0,
            &mut recv,
            bytes,
            (),
            arm,
            call.runtime,
            slot::Vacant::new(&mut output),
        )
        .map(|(chunk, ())| chunk);
        Self::deliver::<ID, A>((resident, recv), input, call, egress, driver);
    }
}

impl<W: wire::Spec, const G: bool, const C: bool> Input<W> for Delivery<Borrowed, G, C>
where
    Self: Policy,
{
    type Feed<'f, 'w: 'f, 'd: 'w, ID: Identity + 'd>
        = <W::Receive as receive::Policy<W>>::Batch<'f>
    where
        W: 'd;

    fn feed<'a, 'f, 'w: 'a + 'f, 'd: 'w, ID: Identity + 'd, A>(
        input: Self::Feed<'f, 'w, 'd, ID>,
        _: <Tail<'w, 'd, ID, W, Self> as Store>::Stash<'a>,
        _: &Self::Authority<'d, ID::Path>,
        mut app: Pin<&mut A>,
        conn: &mut A::Conn,
        scope: &mut listener::Context<'_, 'w, 'd, ID, A>,
        driver: &mut driver::Local<'d>,
    ) -> ControlFlow<(), Result<Outcome, event::Disposition>>
    where
        W: 'd,
        A: handler::Application<'w, 'd, ID, Wire = W, Input = Self>,
        Tail<'w, 'd, ID, W, Self>: 'a,
    {
        for chunk in input {
            let done = A::receive(app.as_mut(), conn, scope.reborrow(), chunk, driver);
            if !matches!(done, Outcome::Continue) {
                return ControlFlow::Continue(Ok(done));
            }
        }
        ControlFlow::Continue(Ok(Outcome::Continue))
    }

    type Work<'turn, 'd: 'turn>
        = Lease<Return<'turn, schedule::Domain<'d>, Ledger<schedule::Domain<'d>>>, mem::raw::Batch>
    where
        W: 'd;

    fn read<'a, 'bytes, 'turn, 'watch, 'w: 'a, 'd: 'w + 'bytes + 'turn, ID: Identity + 'd, A>(
        (mut resident, mut recv): listener::Selected<'a, 'w, 'd, ID, A>,
        bytes: slot::Occupied<'bytes, crate::Received<'d>>,
        mut arm: bool,
        work: &mut Self::Work<'turn, 'd>,
        call: &mut listener::Dispatch<
            '_,
            'watch,
            'w,
            'd,
            impl listener::Spec<'w, 'd, Id = ID, App = A>,
        >,
        egress: &mut listener::Egress<'w, 'd, ID, A>,
        driver: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
    ) where
        W: 'w + 'd,
        A: handler::Application<'w, 'd, ID, Wire = W, Input = Self>,
    {
        let mut held;
        let input = 'batch: {
            let (txn, end, _, received, ()) = match delivery::admit::<ID, W, Self, _, ()>(
                &mut resident.get_mut().0,
                &mut recv,
                bytes,
                (),
                &mut arm,
                call.runtime,
            ) {
                Err(cause) => break 'batch Err(cause),
                Ok(parts) => parts,
            };
            held = received;
            let input = W::Receive::process::<ID>(txn, held.get_mut().as_mut(), end);
            let count = ExactSizeIterator::len(&input);
            let input = if count == 0 {
                drop(input);
                Err(event::Disposition::Control(event::ControlRecv::NoChunk))
            } else {
                let max =
                    <<W::Receive as receive::Policy<W>>::Batch<'d> as receive::Batch>::MAX_ITEMS;
                // SAFETY: this fresh reservation covers this policy's maximum. Its private
                // remainder has no child loans. The batch guarantees its exact count fits.
                work.limit(max.get() - count);
                Ok(input)
            };
            recv.rearm.queue_if(arm);
            input
        };
        Self::deliver::<ID, A>((resident, recv), input, call, egress, driver);
    }
}
