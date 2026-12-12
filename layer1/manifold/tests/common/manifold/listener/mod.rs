use dope_core::dope_sys::io::reactor::{
    complete::flags::Flow,
    event::{self, Entry, Kind, Reclaimed},
};
use dope_core::io::event::Dispatch;
use std::{
    cell::Cell,
    net::{SocketAddr, TcpListener},
    ops::ControlFlow,
    pin::Pin,
    rc::Rc,
};

use dope_core::{
    driver::{
        self,
        life::{self, finish::Finish},
        route::{self, KeyTag, kind},
        schedule, settings,
    },
    executor,
    io::{
        event::{Selected, net::accept},
        fd::handles::Descriptor,
        socket::{self, install::Install, option::Set},
    },
};
use dope_manifold::{
    app::env,
    network::listener::{self, handler},
};
use dope_net::tcp::Tcp;
use dope_test::{
    harness::{
        observe::VecCellExt as _,
        signals::{Gate, Progress as _},
    },
    reclaim::Reports,
};
use o3::{depot::capacity, mem::slot};

pub mod coupled;
pub mod defer;
pub mod egress;
pub mod pipeline;
pub mod probes;
pub mod terminal;
pub mod trace;

#[derive(Default)]
pub struct Trace {
    pub(crate) accepts: Cell<usize>,
    pub(crate) tunings: Cell<usize>,
    pub(crate) active_after_tuning: Cell<Option<capacity::Count>>,
    pub(crate) send_shutdowns: Cell<Vec<(capacity::Count, usize)>>,
}

impl Trace {
    pub fn accepts(&self) -> usize {
        self.accepts.get()
    }

    pub fn tunings(&self) -> usize {
        self.tunings.get()
    }

    pub fn tuned(&self) -> Option<capacity::Count> {
        self.active_after_tuning.get()
    }
}

pub enum CancelAt<'d> {
    Tuning,
    Send,
    Retain(Cell<Option<(Flow, Result<Descriptor<'d>, accept::Failure>)>>),
}

#[pin_project::pin_project]
pub struct Cancel<'watch, 'd, A, E>
where
    A: handler::Application<'d, 'd, KeyTag<0>>,
    E: env::Spec<Wire = A::Wire>,
    A::Peer: handler::For<<E::Transport as dope_net::Transport>::Prepared>,
{
    #[pin]
    pub(crate) listener: listener::Listener<'watch, 'd, 'd, KeyTag<0>, A, E>,
    pub(crate) at: CancelAt<'d>,
    pub(crate) trace: Rc<Trace>,
    pub(crate) gate: Gate,
}

impl<'watch, 'd, A, E> executor::raw::Layout<'d> for Cancel<'watch, 'd, A, E>
where
    A: handler::Application<'d, 'd, KeyTag<0>>,
    E: env::Spec<Wire = A::Wire>,
    A::Peer: handler::For<<E::Transport as dope_net::Transport>::Prepared>,
{
    type Scope =
        <listener::Listener<'watch, 'd, 'd, KeyTag<0>, A, E> as executor::raw::Layout<'d>>::Scope;
    type ParkPlan = <listener::Listener<'watch, 'd, 'd, KeyTag<0>, A, E>
        as executor::raw::Layout<'d>>::ParkPlan;
}

// SAFETY: the pinned listener remains installed through finish. Retain consumes
// only one nonterminal accept and owns its descriptor until release. All other
// completions retain their admitted scope; shutdown precedes their dispatch.
unsafe impl<'watch, 'd, A, E> executor::raw::App<'d> for Cancel<'watch, 'd, A, E>
where
    A: handler::Application<'d, 'd, KeyTag<0>>,
    E: env::Spec<Wire = A::Wire>,
    A::Peer: handler::For<<E::Transport as dope_net::Transport>::Prepared>,
    listener::Listener<'watch, 'd, 'd, KeyTag<0>, A, E>: executor::raw::App<'d>,
{
    const ROUTES: settings::Routes =
        <listener::Listener<'watch, 'd, 'd, KeyTag<0>, A, E> as executor::raw::App<'d>>::ROUTES;
    const WAKE_ROUTES: settings::Routes = Self::ROUTES;
    const PARK: bool = true;

    unsafe fn park<'app, 'driver, 'turn>(
        app: Pin<&'app mut Self>,
        turn: schedule::Turn<'turn, 'd>,
        driver: &'driver mut life::Lifecycle<
            'd,
            impl event::Report<Event = crate::common::Reported>,
        >,
    ) where
        'd: 'driver + 'turn,
    {
        // SAFETY: the same admitted listener remains pinned in this root.
        unsafe {
            executor::raw::App::park(app.project().listener, turn, &mut *driver);
        }
    }

    fn shutdown(
        app: Pin<&mut Self>,
        turn: schedule::Turn<'_, 'd>,
        driver: &mut life::Lifecycle<'d, impl event::Report<Event = crate::common::Reported>>,
    ) {
        executor::raw::App::shutdown(app.project().listener, turn, &mut *driver);
    }

    fn progress<const STOP: bool>(
        app: Pin<&Self>,
        view: executor::raw::Progress<'_, '_, 'd>,
        state: Option<&mut schedule::Waits<'d>>,
    ) -> ControlFlow<()> {
        executor::raw::App::progress::<STOP>(app.project_ref().listener, view, state)
    }

    fn dispatch<'event>(
        owner: Pin<&mut Self>,
        done: Dispatch<'event, 'd, Self::Scope>,
        turn: schedule::Turn<'_, 'd>,
        driver: &mut life::Lifecycle<'d, impl event::Report<Event = crate::common::Reported>>,
    ) -> ControlFlow<Dispatch<'event, 'd, Self::Scope>> {
        let mut this = owner.project();
        let accept = matches!(done.as_ref(), Kind::Accept(_));
        let tuning = matches!(done.as_ref(), Kind::Tuning(_));
        let pending = match (&*this.at, done.as_ref()) {
            (CancelAt::Tuning, Kind::Accept(event)) => event
                .data()
                .as_ref()
                .ok()
                .map(|fd| fd.ready_handle().target().key()),
            _ => None,
        };
        let cancel = match this.at {
            CancelAt::Tuning => tuning,
            CancelAt::Send => matches!(done.as_ref(), Kind::Send(_)),
            CancelAt::Retain(_) => false,
        };
        let done = match (done.select(), &mut *this.at) {
            (Selected::Accept(member), CancelAt::Retain(slot)) if this.gate.hits() == 0 => {
                let (_, flow, outcome) = Entry::accepted(member.into_slot());
                let accepted = outcome.map(slot::Occupied::into_inner);
                slot.set(Some((flow, accepted)));
                this.gate.hit();
                return ControlFlow::Continue(());
            }
            (selected, _) => selected.dispatch(),
        };
        let before = this.listener.as_ref().get_ref().len();
        if cancel {
            if matches!(this.at, CancelAt::Send) {
                this.trace.send_shutdowns.push((
                    this.listener.as_ref().get_ref().capacity(),
                    turn.reborrow().maint().remaining(),
                ));
            }
            executor::raw::App::shutdown(this.listener.as_mut(), turn.reborrow(), &mut *driver);
        }
        let result = executor::raw::App::dispatch(
            this.listener.as_mut(),
            done,
            turn.reborrow(),
            &mut *driver,
        );
        if let Some(key) = pending {
            assert_eq!(
                driver.driver_ref().ready().try_activate(key),
                Err(schedule::ready::Stale)
            );
        }
        if accept
            && matches!(result, ControlFlow::Continue(()))
            && this.listener.as_ref().get_ref().len() > before
        {
            this.trace.accepts.set(this.trace.accepts.get() + 1);
        }
        if tuning {
            this.trace.tunings.set(this.trace.tunings.get() + 1);
            this.trace
                .active_after_tuning
                .set(Some(this.listener.as_ref().get_ref().len()));
        }
        if cancel {
            this.gate.hit();
        }
        result
    }

    fn finish(
        app: Pin<&mut Self>,
        install: life::Install<'_, 'd>,
        finish: &mut Finish<'_, 'd, impl event::Report<Event = crate::common::Reported>>,
    ) {
        executor::raw::App::finish(app.project().listener, install, finish);
    }

    unsafe fn activate<'app, 'driver, 'turn>(
        app: Pin<&'app mut Self>,
        target: route::Erased<'d, kind::Any>,
        turn: schedule::Turn<'turn, 'd>,
        driver: &'driver mut life::Lifecycle<
            'd,
            impl event::Report<Event = crate::common::Reported>,
        >,
    ) -> ControlFlow<()>
    where
        'd: 'driver + 'turn,
    {
        // SAFETY: this is the same installed listener and its admitted wake route.
        unsafe { executor::raw::App::activate(app.project().listener, target, turn, &mut *driver) }
    }
}

pub mod finish;

pub struct Exhaustion<'a> {
    pub(crate) reports: Reports<1>,
    pub(crate) failures: &'a Gate,
}

impl event::Report for Exhaustion<'_> {
    type Event = crate::common::Reported;

    fn report(&mut self, event: crate::common::Reported) {
        if matches!(&event, Reclaimed::AcceptRoute { .. }) {
            self.failures.hit();
        }
        event::Report::report(&mut self.reports, event);
    }
}

pub struct Native;

impl dope_net::Transport for Native {
    type Addr = SocketAddr;
    type Prepared = socket::Inet;
    type StreamConfig = <Tcp as dope_net::Transport>::StreamConfig;

    fn options(config: Self::StreamConfig) -> Set {
        <Tcp as dope_net::Transport>::options(config)
    }
}

impl dope_net::Listen for Native {
    type ListenerConfig = <Tcp as dope_net::Listen>::ListenerConfig;
    type BoundListener = TcpListener;

    fn bind<'d>(
        driver: &mut driver::Local<'d>,
        addr: &SocketAddr,
        cap: socket::Backlog,
        config: &Self::ListenerConfig,
        options: &mut Set,
    ) -> Result<(Descriptor<'d>, SocketAddr), dope_net::BindingError> {
        <Tcp as dope_net::Listen>::bind(driver, addr, cap, config, options)
    }

    fn adopt<'d>(
        driver: &mut driver::Local<'d>,
        bound: TcpListener,
    ) -> Result<(Descriptor<'d>, SocketAddr), dope_net::BindingError> {
        Install::adopt_stream(&mut *driver, bound.into()).map_err(dope_net::BindingError::Bootstrap)
    }
}
