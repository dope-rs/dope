#![deny(unsafe_code)]

use crate::{
    conn::{id, wire::ingress::events},
    runtime::{
        endpoint::{Endpoint, Native, Schedule, owner, udp},
        mux::{handler, output::quantum::Quantum},
        receive::Storage,
    },
};
use dope::core::driver::{
    self, route,
    schedule::{app, clock},
    settings,
};
use dope::core::executor::work::Cycle;
use o3::{buffer, mem::quota};
use std::{net, pin};

/// Endpoint execution with no app scheduler.
pub struct Idle {
    work: Net,
}

impl Idle {
    pub(in crate::runtime::endpoint) fn new() -> Self {
        Self { work: Net::FIRST }
    }
}

#[derive(Clone, Copy, Eq, PartialEq, dope::WorkGraph)]
#[repr(u8)]
pub(in crate::runtime) enum Net {
    Output,
    Transport,
}

impl<'d, const ID: u8, H, B, M, Q, U: udp::Protocol> Schedule<'d>
    for Endpoint<'d, ID, H, B, Idle, M, Native<'d, ID, H, B, Q, U>>
where
    H: handler::Handler<'d, ID, B, id::Driver<'d>>,
    B: Storage<'d>,
    M: owner::Binding<'d, ID>,
    Q: buffer::Residency + buffer::raw::Source,
    for<'h, 'peer> pin::Pin<&'h mut H>:
        events::Sink<id::Handle<id::Driver<'d>, ID>, &'peer net::SocketAddr>,
{
    type Cycle = Net;
    type Context = Quantum;
    const ROUTES: settings::Routes = settings::Routes::singleton::<route::KeyTag<ID>>();

    fn cursor(self: pin::Pin<&mut Self>) -> &mut Net {
        &mut self.project().app.work
    }
    fn step(
        mut self: pin::Pin<&mut Self>,
        source: Net,
        now: clock::Moment<'d>,
        work: app::Work<'_, 'd>,
        _: &mut driver::Local<'d>,
        quantum: &mut Quantum,
    ) -> quota::Admission<bool> {
        match source {
            Net::Output => self.as_mut().output(work, quantum),
            Net::Transport => self.project().mux.transport(now, work),
        }
    }
}
