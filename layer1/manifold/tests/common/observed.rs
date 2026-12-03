use dope_core::io::event::Dispatch;
use o3::buffer::storage;
use dope_manifold::network::connection::egress::{self, exec::Fallible};
use std::{cell::Cell, convert::Infallible, mem::MaybeUninit, ops::ControlFlow, pin::Pin, rc::Rc};

use dope_core::{
    driver::{self, life, route::KeyTag, schedule, settings},
    executor, io,
    random::Seed,
};
use dope_manifold::{
    app::receive,
    network::listener::{
        conn,
        handler::{self, failures},
    },
};
use dope_test::harness::signals::Gate;
use o3::buffer::{bytes::TryRetain, resident};
use o3::mem::slot;

use crate::common::manifold::listener::finish::close::control::Control;

#[derive(Default)]
pub struct State {
    pub(crate) hold: Cell<bool>,
    pub(crate) intercepted: Gate,
    pub(crate) parked: Cell<bool>,
    pub(crate) exhausted: Cell<bool>,
    pub(crate) early: Cell<usize>,
    pub(crate) received: Gate,
    pub(crate) bytes: Cell<usize>,
}

pub struct App(pub(crate) Rc<State>);

impl<'w, 'd: 'w> handler::Application<'w, 'd, KeyTag<0>> for App {
    type Build = Infallible;
    type Conn = bool;
    type Wire = Control;
    type WireFailure = failures::Close;
    type Egress = storage::Shared<resident::State<'d>>;
    type EgressTag = ();
    type EgressMode = Fallible;
    type Input = receive::Coupled<true>;

    fn build_failed(self: Pin<&mut Self>, cause: Infallible) {
        match cause {}
    }

    fn connection(self: Pin<&Self>, _: &Seed) -> Result<bool, Infallible> {
        Ok(true)
    }

    fn accept(
        self: Pin<&mut Self>,
        _: &mut bool,
        conn: conn::Ctx<'_, 'w, 'd, KeyTag<0>, Control, storage::Shared<resident::State<'d>>, (), Fallible>,
    ) -> receive::Outcome {
        conn.wake_target().wake();
        receive::Outcome::Continue
    }

    fn is_blocked(
        self: Pin<&Self>,
        state: &bool,
        _: conn::Ref<'_, 'w, 'd, KeyTag<0>, Control>,
        pending: egress::Pending,
    ) -> bool {
        *state || matches!(pending, egress::Pending::Present)
    }

    fn activate<'e>(
        self: Pin<&mut Self>,
        state: &mut bool,
        conn: conn::Ctx<'e, 'w, 'd, KeyTag<0>, Control, storage::Shared<resident::State<'d>>, (), Fallible>,
        _: &mut driver::Local<'d>,
    ) {
        if !self.0.parked.get() {
            conn.wake_target().wake();
        } else if *state {
            *state = false;
            while conn.work().permit().is_some() {}
            self.0.exhausted.set(true);
        }
    }

    fn receive<'call, R: TryRetain>(
        self: Pin<&mut Self>,
        _: &mut bool,
        _: conn::Ctx<'_, 'w, 'd, KeyTag<0>, Control, storage::Shared<resident::State<'d>>, (), Fallible>,
        chunk: R,
        _: &mut driver::Local<'d>,
    ) -> receive::Outcome
    where
        'w: 'call,
    {
        self.0
            .early
            .set(self.0.early.get() + usize::from(!self.0.exhausted.get()));
        self.0.bytes.set(self.0.bytes.get() + chunk.as_ref().len());
        self.0.received.hit();
        receive::Outcome::Continue
    }
}

#[pin_project::pin_project]
pub struct Observed<'d, M: executor::raw::Layout<'d>> {
    #[pin]
    pub(crate) listener: M,
    pub(crate) state: Rc<State>,
    pub(crate) pending: Option<io::event::Retained<'d, M::Scope>>,
}

impl<'d, M: executor::raw::Layout<'d>> executor::raw::Layout<'d> for Observed<'d, M> {
    type Scope = M::Scope;
    type ParkPlan = ();
}

// SAFETY: every lifecycle and dispatch operation retains the installed listener;
// one owned native completion is replayed unchanged before listener maintenance.
unsafe impl<'d, M> executor::raw::App<'d> for Observed<'d, M>
where
    M: executor::raw::App<'d, ParkPlan = ()>,
{
    const ROUTES: settings::Routes = M::ROUTES;
    const DISPATCH_ROUTES: settings::Routes = M::DISPATCH_ROUTES;
    const WAKE_ROUTES: settings::Routes = M::WAKE_ROUTES;
    const COORDS: usize = M::COORDS;
    const PARK: bool = true;

    fn admit(
        app: Pin<&Self>,
        needs: &mut settings::claim::Needs,
    ) -> Result<(), settings::errors::Claim> {
        M::admit(app.project_ref().listener, needs)
    }

    fn install(app: Pin<&mut Self>, install: life::Install<'_, 'd>) {
        M::install(app.project().listener, install);
    }

    unsafe fn released(app: Pin<&mut Self>) {
        // SAFETY: all clients of the same pinned listener have ended.
        unsafe { M::released(app.project().listener) };
    }

    unsafe fn activate<'app, 'driver, 'turn>(
        app: Pin<&'app mut Self>,
        target: driver::route::Erased<'d, driver::route::kind::Any>,
        turn: schedule::Turn<'turn, 'd>,
        driver: &'driver mut life::Lifecycle<'d, impl io::Report>,
    ) -> bool
    where
        'd: 'driver + 'turn,
    {
        // SAFETY: the target and authority retain this same installed listener.
        unsafe { M::activate(app.project().listener, target, turn, driver) }
    }

    fn has_dispatch_owner(app: Pin<&Self>, route: driver::route::Route) -> bool {
        M::has_dispatch_owner(app.project_ref().listener, route)
    }

    unsafe fn park<'app, 'driver, 'turn>(
        mut app: Pin<&'app mut Self>,
        turn: schedule::Turn<'turn, 'd>,
        driver: &'driver mut life::Lifecycle<'d, impl io::Report>,
    ) where
        'd: 'driver + 'turn,
    {
        let mut this = app.as_mut().project();
        if !this.state.hold.get()
            && let Some(done) = this.pending.take()
        {
            let mut output = MaybeUninit::uninit();
            let done = done.dispatch(slot::raw::Vacant::new(&mut output));
            if let ControlFlow::Break(done) =
                M::dispatch(this.listener.as_mut(), done, turn.reborrow(), &mut *driver)
            {
                *this.pending = Some(done.retain().0);
            }
        }
        // SAFETY: this is the unchanged pinned listener of the installed wrapper.
        unsafe {
            M::park(this.listener, turn, driver);
        }
    }

    fn shutdown(
        app: Pin<&mut Self>,
        turn: schedule::Turn<'_, 'd>,
        driver: &mut life::Lifecycle<'d, impl io::Report>,
    ) {
        let this = app.project();
        this.state.hold.set(false);
        M::shutdown(this.listener, turn, driver);
    }

    fn finish(
        app: Pin<&mut Self>,
        install: life::Install<'_, 'd>,
        finish: &mut life::finish::Finish<'_, 'd, impl io::Report>,
    ) {
        M::finish(app.project().listener, install, finish);
    }

    fn progress<const STOP: bool>(
        app: Pin<&Self>,
        view: executor::raw::Progress<'_, '_, 'd>,
        state: Option<&mut schedule::Waits<'d>>,
    ) -> ControlFlow<()> {
        M::progress::<STOP>(app.project_ref().listener, view, state)
    }

    fn dispatch<'event>(
        owner: Pin<&mut Self>,
        done: Dispatch<'event, 'd, Self::Scope>,
        turn: schedule::Turn<'_, 'd>,
        driver: &mut life::Lifecycle<'d, impl io::Report>,
    ) -> ControlFlow<Dispatch<'event, 'd, Self::Scope>> {
        let this = owner.project();
        let (received, hold) = match done.as_ref() {
            io::event::Kind::RecvData(_) => (true, this.state.hold.get()),
            io::event::Kind::RecvEof(_)
            | io::event::Kind::RecvCancelled(_)
            | io::event::Kind::RecvExhausted(_)
            | io::event::Kind::RecvStarved(_)
            | io::event::Kind::RecvFailed(_) => (true, false),
            io::event::Kind::Connect(_) => (false, this.state.hold.get()),
            _ => (false, false),
        };
        if hold {
            assert!(this.pending.is_none(), "one held native completion");
            *this.pending = Some(done.retain().0);
            this.state.intercepted.hit();
            return ControlFlow::Continue(());
        }
        let result = M::dispatch(this.listener, done, turn, driver);
        if received && matches!(result, ControlFlow::Continue(())) {
            this.state.parked.set(true);
        }
        result
    }
}
