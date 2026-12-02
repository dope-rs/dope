use std::{cell::Cell, ops::ControlFlow, pin::Pin, rc::Rc};

use dope_core::{
    driver::{
        life,
        route::{self, KeyTag},
        schedule, settings,
    },
    executor,
    io::{
        self,
        event::{Kind, Selected, batch::Flow, net::accept},
        fd::handles::Descriptor,
    },
};
use dope_manifold::{
    app::env,
    network::listener::{self, handler},
};
use dope_test::{
    fibers::{Run, Wait},
    harness::{
        observe::VecCellExt as _,
        signals::{Gate, Progress as _},
    },
};
use o3::depot::capacity;

pub mod accept_error;
pub mod coupled;
pub mod defer;
pub mod egress;
pub mod pipeline;
pub mod probes;
pub mod terminal;
pub mod trace;

pub fn reached(outcome: Result<Wait, Run>, actual: u32, want: u32) {
    assert_eq!(
        outcome.expect("drive progress"),
        Wait::Reached,
        "{actual} of {want} hits"
    );
}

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
    Retain(Cell<Option<Descriptor<'d>>>),
}

#[pin_project::pin_project]
pub struct Cancel<'watch, 'd, A, E>
where
    A: handler::Application<'d, 'd, KeyTag<0>>,
    E: env::Spec<Wire = A::Wire>,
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
    listener::Listener<'watch, 'd, 'd, KeyTag<0>, A, E>: executor::raw::App<'d>,
{
    const ROUTES: settings::Routes =
        <listener::Listener<'watch, 'd, 'd, KeyTag<0>, A, E> as executor::raw::App<'d>>::ROUTES;
    const WAKE_ROUTES: settings::Routes = Self::ROUTES;
    const PARK: bool = true;

    unsafe fn park<'app, 'driver, 'turn>(
        app: Pin<&'app mut Self>,
        turn: schedule::Turn<'turn, 'd>,
        driver: &'driver mut life::Lifecycle<'d, impl io::Report>,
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
        driver: &mut life::Lifecycle<'d, impl io::Report>,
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
        done: executor::raw::Dispatch<'event, 'd, Self::Scope>,
        turn: schedule::Turn<'_, 'd>,
        driver: &mut life::Lifecycle<'d, impl io::Report>,
    ) -> ControlFlow<executor::raw::Dispatch<'event, 'd, Self::Scope>> {
        let mut this = owner.project();
        let accept = matches!(done.as_ref(), Kind::Accept(_));
        let tuning = matches!(done.as_ref(), Kind::Tuning(_));
        let cancel = match this.at {
            CancelAt::Tuning => tuning,
            CancelAt::Send => matches!(done.as_ref(), Kind::Send(_)),
            CancelAt::Retain(_) => false,
        };
        let done = match (done.select(), &mut *this.at) {
            (Selected::Accept(member), CancelAt::Retain(slot)) if this.gate.hits() == 0 => {
                let (_, flow, outcome) = accept::Completion::consume(member.into_occupied());
                assert_eq!(flow, Flow::More, "retain only a multishot prefix");
                let accepted = match outcome {
                    accept::Outcome::Accepted(accepted) => Ok(accepted.into_inner()),
                    accept::Outcome::Failed(cause) => Err(cause),
                }
                .expect("first native accept");
                slot.set(Some(accepted));
                this.gate.hit();
                return ControlFlow::Continue(());
            }
            (selected, _) => selected.into_dispatch(),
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
        finish: &mut life::finish::Finish<'_, 'd, impl io::Report>,
    ) {
        executor::raw::App::finish(app.project().listener, install, finish);
    }

    unsafe fn activate<'app, 'driver, 'turn>(
        app: Pin<&'app mut Self>,
        target: route::Erased<'d, route::kind::Any>,
        turn: schedule::Turn<'turn, 'd>,
        driver: &'driver mut life::Lifecycle<'d, impl io::Report>,
    ) -> bool
    where
        'd: 'driver + 'turn,
    {
        // SAFETY: this is the same installed listener and its admitted wake route.
        unsafe { executor::raw::App::activate(app.project().listener, target, turn, &mut *driver) }
    }
}

pub mod finish;

pub struct ResourceReports<'a> {
    pub(crate) reports: dope_test::reclaim::Reports<1>,
    pub(crate) failures: &'a Gate,
}

impl io::Report for ResourceReports<'_> {
    fn report(&mut self, event: io::Reclaimed) {
        if let io::Reclaimed::AcceptRoute { cause, .. } = &event {
            assert!(cause.is_resource());
            self.failures.hit();
        }
        io::Report::report(&mut self.reports, event);
    }
}
