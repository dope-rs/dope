use super::{Provided, Run, Work, WorkGraph};
use crate::{
    conn::id,
    runtime::{
        endpoint::{Endpoint, Schedule, owner},
        mux::{self, handler},
    },
    stream,
};
use dope::core::{
    driver::{self, route, schedule, settings},
    executor::{
        self,
        work::{Arbiter, Cycle},
    },
    io,
};
use o3::mem::quota;
use std::{ops::ControlFlow, pin};

#[derive(Clone, Copy, Eq, PartialEq)]
pub(in crate::runtime) struct TransportWork;

impl Cycle for TransportWork {
    const FIRST: Self = Self;
    const SLOTS: usize = 1;
    fn next(self) -> Self {
        self
    }
}

impl<'d, const ID: u8, const TO: u8, H> Schedule<'d>
    for Endpoint<'d, ID, H, stream::RecvBuffer<'d, false>, (), owner::Owned, Provided<'d, ID, TO>>
where
    H: handler::Handler<'d, ID, stream::RecvBuffer<'d, false>, id::Driver<'d>>,
    for<'h> pin::Pin<&'h mut H>: stream::release::Sink<id::Handle<id::Driver<'d>, ID>>,
{
    type Cycle = TransportWork;
    type Context = ();
    const ROUTES: settings::Routes = settings::Routes::EMPTY;

    fn cursor(self: pin::Pin<&Self>) -> Arbiter<TransportWork> {
        Arbiter::new()
    }
    fn account(self: pin::Pin<&mut Self>, _: TransportWork) {}
    fn step(
        self: pin::Pin<&mut Self>,
        _: TransportWork,
        now: schedule::clock::Moment<'d>,
        work: schedule::app::Work<'_, 'd>,
        _: &mut driver::Local<'d>,
        _: &mut (),
    ) -> quota::Admission<bool> {
        self.project().mux.transport(now, work)
    }
}

impl<'d, const ID: u8, const TO: u8, H, A> Schedule<'d>
    for Endpoint<
        'd,
        ID,
        H,
        stream::RecvBuffer<'d, false>,
        Run<'d, ID, A>,
        owner::Owned,
        Provided<'d, ID, TO>,
    >
where
    H: handler::Handler<'d, ID, stream::RecvBuffer<'d, false>, id::Driver<'d>>,
    A: mux::app::Driver<'d, H, ID, stream::RecvBuffer<'d, false>>,
    for<'h> pin::Pin<&'h mut H>: stream::release::Sink<id::Handle<id::Driver<'d>, ID>>,
{
    type Cycle = Work;
    type Context = ();
    const ROUTES: settings::Routes = settings::Routes::singleton::<route::KeyTag<ID>>();

    fn cursor(self: pin::Pin<&Self>) -> WorkGraph {
        self.get_ref().app.work
    }
    fn account(self: pin::Pin<&mut Self>, source: Work) {
        self.project().app.work.account(source);
    }
    fn step(
        self: pin::Pin<&mut Self>,
        source: Work,
        now: schedule::clock::Moment<'d>,
        work: schedule::app::Work<'_, 'd>,
        driver: &mut driver::Local<'d>,
        _: &mut (),
    ) -> quota::Admission<bool> {
        let mut this = self.project();
        match source {
            Work::Application => {
                let mux = this.mux.as_mut().project();
                if mux::app::has_work(&this.app.app, mux.handler.as_ref(), mux.state) {
                    mux::app::drive(
                        &mut this.app.app,
                        mux.handler,
                        mux.state,
                        this.app.ready.target(),
                        now,
                        work,
                        driver,
                    )
                } else {
                    quota::Admission::Empty
                }
            }
            Work::Transport => this.mux.transport(now, work),
        }
    }

    fn has_work(owner: pin::Pin<&Self>) -> bool {
        let this = owner.project_ref();
        mux::app::has_work(
            &this.app.app,
            this.mux.project_ref().handler,
            &this.mux.state,
        )
    }
}

// SAFETY: each installed root retains the exact router, provided arena loan and
// optional ready slot until retirement. Explicit relay owns all ciphertext transfer.
unsafe impl<'d, const ID: u8, const TO: u8, H, A> executor::raw::App<'d>
    for Endpoint<'d, ID, H, stream::RecvBuffer<'d, false>, A, owner::Owned, Provided<'d, ID, TO>>
where
    H: handler::Handler<'d, ID, stream::RecvBuffer<'d, false>, id::Driver<'d>>,
    for<'h> pin::Pin<&'h mut H>: stream::release::Sink<id::Handle<id::Driver<'d>, ID>>,
    Self: Schedule<'d, Context = ()>,
{
    const ROUTES: settings::Routes = <Self as Schedule<'d>>::ROUTES;
    const DISPATCH_ROUTES: settings::Routes = settings::Routes::EMPTY;
    const WAKE_ROUTES: settings::Routes = <Self as Schedule<'d>>::ROUTES;
    const PARK: bool = true;

    unsafe fn park<'a, 'driver, 'turn>(
        mut owner: pin::Pin<&'a mut Self>,
        turn: schedule::Turn<'turn, 'd>,
        driver: &'driver mut driver::life::Lifecycle<'d, impl io::Report>,
    ) where
        'd: 'driver + 'turn,
    {
        let now = driver.driver_ref().clock().now();
        if owner.as_mut().begin(now, turn.app()) {
            owner.drive_work(now, turn.app(), driver.context(), &mut ());
        }
    }

    fn install(owner: pin::Pin<&mut Self>, _: driver::life::Install<'_, 'd>) {
        owner.project().mux.opened();
    }

    unsafe fn activate<'a, 'driver, 'turn>(
        _: pin::Pin<&'a mut Self>,
        target: route::Erased<'d, route::kind::Any>,
        _: schedule::Turn<'turn, 'd>,
        _: &'driver mut driver::life::Lifecycle<'d, impl io::Report>,
    ) -> bool
    where
        'd: 'driver + 'turn,
    {
        <Self as Schedule<'d>>::ROUTES.has_route(target.route())
    }

    fn shutdown(
        mut owner: pin::Pin<&mut Self>,
        turn: schedule::Turn<'_, 'd>,
        driver: &mut driver::life::Lifecycle<'d, impl io::Report>,
    ) {
        owner.as_mut().project().mux.begin_shutdown();
        owner.drain(driver.driver_ref().clock().now(), turn.app());
    }

    fn progress<const STOP: bool>(
        owner: pin::Pin<&Self>,
        view: executor::raw::Progress<'_, '_, 'd>,
        state: Option<&mut schedule::Waits<'d>>,
    ) -> ControlFlow<()> {
        let this = owner.project_ref();
        if this.mux.state.lifecycle.shutting_down {
            return if this.mux.is_done() {
                ControlFlow::Continue(())
            } else {
                ControlFlow::Break(())
            };
        }
        if <Self as Schedule<'d>>::has_work(owner) {
            return ControlFlow::Break(());
        }
        let output = this.mux.has_output()
            && (this.transport.flush.is_open() || this.transport.arena.has_returned());
        let now = view.clock().now();
        let transport = this.mux.schedule(now.into_raw());
        if output || transport.is_break() {
            return ControlFlow::Break(());
        }
        if let Some(waits) = state
            && let ControlFlow::Continue(Some(at)) = transport
        {
            waits.until(now.deadline_at(at));
        }
        ControlFlow::Continue(())
    }

    fn finish(
        mut owner: pin::Pin<&mut Self>,
        _: driver::life::Install<'_, 'd>,
        proof: &mut driver::life::finish::Finish<'_, 'd, impl io::Report>,
    ) {
        owner.as_mut().project().mux.finish_shutdown(proof);
        owner.project().mux.finalized(None);
    }
}
