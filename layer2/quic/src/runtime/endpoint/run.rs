#![deny(unsafe_code)]

use std::pin;

use dope::core::driver::{
    self, route,
    schedule::{app, clock},
};
use o3::{buffer, mem::quota};

use crate::{
    conn::id,
    runtime::{
        endpoint::{Endpoint, Native, Schedule, owner, reactor},
        mux::{self, handler},
        receive::Storage,
    },
};

use mux::app::Driver;
use mux::output::quantum::Quantum;
use reactor::{Work, WorkGraph};

/// Application scheduler and its endpoint-owned fair-work cursor.
pub struct Run<A> {
    pub(in crate::runtime::endpoint) app: A,
    pub(in crate::runtime::endpoint) work: reactor::WorkGraph,
}

impl<A> Run<A> {
    pub fn new(app: A) -> Self {
        Self {
            app,
            work: reactor::WorkGraph::new(),
        }
    }
}

impl<'d, const ID: u8, H, B, A, M, Q> Schedule<'d>
    for Endpoint<'d, ID, H, B, Run<A>, M, Native<'d, ID, H, B, Q>>
where
    H: handler::Handler<'d, ID, B, id::Driver<'d>>,
    B: Storage<'d>,
    A: Driver<'d, H, ID, B>,
    M: owner::Binding<'d, ID>,
    Q: buffer::Residency + buffer::raw::Source,
    for<'h, 'peer> pin::Pin<&'h mut H>: crate::conn::wire::ingress::events::Sink<
            id::Handle<id::Driver<'d>, ID>,
            &'peer std::net::SocketAddr,
        >,
{
    type Cycle = Work;
    type Context = Quantum;
    const ROUTES: driver::settings::Routes =
        driver::settings::Routes::singleton::<route::KeyTag<ID>>();

    fn cursor(self: pin::Pin<&Self>) -> WorkGraph {
        self.get_ref().app.work
    }
    fn account(self: pin::Pin<&mut Self>, source: Work) {
        self.project().app.work.account(source);
    }

    fn step(
        mut self: pin::Pin<&mut Self>,
        source: Work,
        now: clock::Moment<'d>,
        work: app::Work<'_, 'd>,
        driver: &mut driver::Local<'d>,
        quantum: &mut Quantum,
    ) -> quota::Admission<bool> {
        match source {
            Work::Application => {
                let this = self.project();
                let mux = this.mux.project();
                if mux::app::has_work(&this.app.app, mux.handler.as_ref(), mux.state) {
                    mux::app::drive(
                        &mut this.app.app,
                        mux.handler,
                        mux.state,
                        this.input.as_ref().wake_target(),
                        now,
                        work,
                        driver,
                    )
                } else {
                    quota::Admission::Empty
                }
            }
            Work::Output => self.as_mut().output(work, quantum),
            Work::Transport => self.project().mux.transport(now, work),
        }
    }

    fn has_work(state: pin::Pin<&Self>) -> bool {
        let this = state.project_ref();
        let mux = this.mux.project_ref();
        mux::app::has_work(&this.app.app, mux.handler, mux.state)
    }

    fn accepted(self: pin::Pin<&mut Self>) {
        <A as Driver<'d, H, ID, B>>::accepted(&mut self.project().app.app);
    }
}
