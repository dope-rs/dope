#![deny(unsafe_code)]

use std::{net, pin};

use dope::core::driver::{
    self,
    schedule::{app, clock},
};
use dope::core::executor::work::Cycle;
use o3::{buffer, mem::quota};

use crate::{
    conn::{id, wire::ingress::events},
    runtime::{
        endpoint::{Host, Native, Schedule, native::idle::Net, owner, udp},
        mux::{self, handler},
        receive::Storage,
    },
};

use mux::app::{Driver, drive, has_work};
use mux::output::quantum::{Quantum, Reservation};

#[derive(Clone, Copy, Eq, PartialEq)]
pub(in crate::runtime) enum Work {
    Application,
    Network(Net),
}

const _: () = assert!(size_of::<Work>() == 1);

impl Cycle for Work {
    const FIRST: Self = Self::Application;
    const SLOTS: usize = Net::SLOTS + 1;

    fn next(self) -> Self {
        match self {
            Self::Application => Self::Network(Net::FIRST),
            Self::Network(Net::Output) => Self::Network(Net::Transport),
            Self::Network(Net::Transport) => Self::Application,
        }
    }
}

/// Application scheduler and its endpoint-owned fair-work cursor.
pub struct Run<A> {
    app: A,
    work: Work,
}

impl<A> Run<A> {
    pub fn new(app: A) -> Self {
        Self {
            app,
            work: Work::FIRST,
        }
    }
}

impl<'d, const ID: u8, H, B, A, M, Q, U: udp::Protocol> Schedule<'d, ID>
    for Host<'d, ID, H, B, Run<A>, M, Q, U>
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

    fn cursor(self: pin::Pin<&mut Self>) -> &mut Work {
        &mut self.project().app.work
    }

    fn step(
        self: pin::Pin<&mut Self>,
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
            Work::Network(source) => Native::network(self, source, now, work, quantum),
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
