use dope_core::dope_sys::io::reactor::event::{Kind, Report};
use dope_manifold::network::conn::egress::{self, exec::Fallible};
use o3::buffer::storage;
use std::net::IpAddr;
use std::{cell::Cell, convert::Infallible, mem::MaybeUninit, ops::ControlFlow, pin::Pin, rc::Rc};

use dope_core::{
    driver::{
        self, Seed, life,
        route::{self, KeyTag, kind},
        schedule,
        settings::{self, claim, errors},
    },
    executor,
    io::event::{Dispatch, Retained},
};
use dope_manifold::{
    app::receive,
    network::listener::{
        conn,
        handler::{self, events, failures},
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
    type Activity = events::Enabled;
    type Closing = ();
    type Egress = storage::Shared<resident::State<'d>>;
    type EgressTag = ();
    type EgressMode = Fallible;
    type Input = receive::Coupled<true>;

    fn connection(self: Pin<&Self>, _: &Seed, _: Option<&IpAddr>) -> Result<bool, Infallible> {
        Ok(true)
    }

    fn accept(
        self: Pin<&mut Self>,
        _: &mut bool,
        conn: conn::Ctx<'_, 'w, 'd, KeyTag<0>, Control, Self::Egress, (), Fallible>,
    ) -> receive::Outcome {
        conn.control().wake_target().wake();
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

    fn receive<'call, R: TryRetain>(
        self: Pin<&mut Self>,
        _: &mut bool,
        _: conn::Ctx<'_, 'w, 'd, KeyTag<0>, Control, Self::Egress, (), Fallible>,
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

impl<'w, 'd: 'w> events::Activity<'w, 'd, KeyTag<0>, Self> for App {
    fn wake(
        self: Pin<&mut Self>,
        state: &mut bool,
        conn: conn::Ctx<
            '_,
            'w,
            'd,
            KeyTag<0>,
            Control,
            storage::Shared<resident::State<'d>>,
            (),
            Fallible,
        >,
        _: &mut driver::Local<'d>,
        reason: events::Wake,
    ) {
        if let events::Wake::Activate = reason {
            if !self.0.parked.get() {
                conn.control().wake_target().wake();
            } else if *state {
                *state = false;
                while conn.work().permit().is_some() {}
                self.0.exhausted.set(true);
            }
        }
    }
}

#[pin_project::pin_project]
pub struct Observed<'d, M: executor::raw::Layout<'d>> {
    #[pin]
    pub(crate) listener: M,
    pub(crate) state: Rc<State>,
    pub(crate) pending: Option<Retained<'d, M::Scope>>,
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

    fn admit(app: Pin<&Self>, needs: &mut claim::Needs) -> Result<(), errors::Claim> {
        M::admit(app.project_ref().listener, needs)
    }

    fn child(app: Pin<&mut Self>) -> Option<Pin<&mut impl executor::raw::App<'d>>> {
        Some(app.project().listener)
    }

    unsafe fn activate<'app, 'driver, 'turn>(
        app: Pin<&'app mut Self>,
        target: route::Erased<'d, kind::Any>,
        turn: schedule::Turn<'turn, 'd>,
        driver: &'driver mut life::Lifecycle<'d, impl Report<Event = crate::common::Reported>>,
    ) -> ControlFlow<()>
    where
        'd: 'driver + 'turn,
    {
        // SAFETY: the target and authority retain this same installed listener.
        unsafe { M::activate(app.project().listener, target, turn, driver) }
    }

    fn has_receiver(app: Pin<&Self>, route: route::Route) -> bool {
        M::has_receiver(app.project_ref().listener, route)
    }

    unsafe fn park<'app, 'driver, 'turn>(
        mut app: Pin<&'app mut Self>,
        turn: schedule::Turn<'turn, 'd>,
        driver: &'driver mut life::Lifecycle<'d, impl Report<Event = crate::common::Reported>>,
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
        driver: &mut life::Lifecycle<'d, impl Report<Event = crate::common::Reported>>,
    ) {
        let this = app.project();
        this.state.hold.set(false);
        M::shutdown(this.listener, turn, driver);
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
        driver: &mut life::Lifecycle<'d, impl Report<Event = crate::common::Reported>>,
    ) -> ControlFlow<Dispatch<'event, 'd, Self::Scope>> {
        let this = owner.project();
        let (received, hold) = match done.as_ref() {
            Kind::RecvData(_) => (true, this.state.hold.get()),
            Kind::RecvEof(_)
            | Kind::RecvCancelled(_)
            | Kind::RecvExhausted(_)
            | Kind::RecvStarved(_)
            | Kind::RecvFailed(_) => (true, false),
            Kind::Connect(_) => (false, this.state.hold.get()),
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
