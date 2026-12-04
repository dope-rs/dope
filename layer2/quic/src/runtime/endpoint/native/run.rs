#![deny(unsafe_code)]

use std::{net, pin};

use dope::core::driver::{
    self, route,
    schedule::{app, clock},
    settings,
};
use dope::core::executor::work::Cycle;
use o3::{buffer, mem::quota};

use crate::{
    conn::{id, wire::ingress::events},
    runtime::{
        endpoint::{Endpoint, Native, Schedule, owner, udp},
        mux::{self, handler},
        receive::Storage,
    },
};

use mux::app::{Driver, drive, has_work};
use mux::output::quantum::{Quantum, Reservation};

#[derive(Clone, Copy, Eq, PartialEq, dope::WorkGraph)]
#[repr(u8)]
pub(in crate::runtime) enum Work {
    Application,
    Output,
    Transport,
}

/// Application scheduler and its endpoint-owned fair-work cursor.
pub struct Run<A> {
    pub(in crate::runtime::endpoint) app: A,
    pub(in crate::runtime::endpoint) work: Work,
}

impl<A> Run<A> {
    pub fn new(app: A) -> Self {
        Self {
            app,
            work: Work::FIRST,
        }
    }
}

impl<'d, const ID: u8, H, B, A, M, Q, U: udp::Protocol> Schedule<'d>
    for Endpoint<'d, ID, H, B, Run<A>, M, Native<'d, ID, H, B, Q, U>>
where
    H: handler::Handler<'d, ID, B, id::Driver<'d>>,
    B: Storage<'d>,
    A: Driver<'d, H, ID, B>,
    M: owner::Binding<'d, ID>,
    Q: buffer::Residency + buffer::raw::Source,
    for<'h, 'peer> pin::Pin<&'h mut H>:
        events::Sink<id::Handle<id::Driver<'d>, ID>, &'peer net::SocketAddr>,
{
    type Cycle = Work;
    type Context = Quantum;
    const ROUTES: settings::Routes = settings::Routes::singleton::<route::KeyTag<ID>>();

    fn cursor(self: pin::Pin<&mut Self>) -> &mut Work {
        &mut self.project().app.work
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
                if has_work(&this.app.app, mux.handler.as_ref(), mux.state) {
                    drive(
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
        has_work(&this.app.app, mux.handler, mux.state)
    }

    fn commit<'q>(self: pin::Pin<&mut Self>, grant: Reservation<'q>) -> &'q Quantum {
        if let Some(observer) = <A as Driver<'d, H, ID, B>>::admission(&mut self.project().app.app)
        {
            handler::Observe::observe(observer, ());
        }
        grant.commit()
    }
}
