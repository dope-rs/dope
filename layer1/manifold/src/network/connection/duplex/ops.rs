use dope_core::{
    driver::{
        self, result, retained::flight, route, route::kind,
    },
    io::{event::batch::Flow, fd::handles},
};

use crate::network::connection::duplex::{receive, sending, state};

pub(in crate::network::connection) enum Shutdown {
    Armed,
    Busy,
    Submitted,
    Complete,
    Rejected(result::SubmitError),
}

/// One connection's compact operation state and exact kernel authorities.
/// Flight-bearing transitions are deliberately available only through this
/// owner so phase and authority cannot be mutated through separate objects.
pub(crate) struct State<'d> {
    pub(crate) recv: receive::Receive<'d>,
    pub(crate) lifecycle: state::State,
    pub(crate) sending: sending::Sending<'d>,
}

impl<'d> State<'d> {
    pub(super) fn new() -> Self {
        Self {
            recv: receive::Receive::new(),
            lifecycle: state::State::new(),
            sending: sending::Sending::new(),
        }
    }

    pub(in crate::network::connection) fn arm_recv(
        &mut self,
        flight: flight::Flight<'d, kind::Recv>,
    ) {
        self.recv.armed(flight);
    }

    /// Observes one fresh backend completion exactly once. Terminal authority
    /// is consumed before delivery can defer or fail.
    pub(in crate::network::connection) fn observe_recv(
        &mut self,
        target: route::Erased<'d, kind::Recv>,
        flow: Flow,
        close: bool,
    ) -> Option<receive::Observation> {
        self.recv.observe(target, flow, close)
    }

    pub(in crate::network::connection) fn shutdown<Tag: route::Tag + route::Select<kind::Send>>(
        &mut self,
        driver: &mut driver::Local<'d>,
        slots: &flight::Slots<'d, Tag>,
        fd: &handles::Descriptor<'d>,
        target: route::Target<'d, Tag>,
    ) -> Shutdown {
        match self.lifecycle.close.take_write() {
            state::Shutdown::Pending => return Shutdown::Busy,
            state::Shutdown::Ready => {}
            state::Shutdown::Submitted => return Shutdown::Submitted,
            state::Shutdown::Complete => return Shutdown::Complete,
        }
        match self.sending.shutdown(driver, slots, fd, target) {
            sending::Shutdown::Armed => {
                self.lifecycle.close.arm_write();
                Shutdown::Armed
            }
            sending::Shutdown::Busy => Shutdown::Busy,
            sending::Shutdown::Rejected(error) => Shutdown::Rejected(error),
        }
    }
}

const _: () = {
    use std::mem;

    let fields = mem::size_of::<sending::Sending<'_>>()
        + mem::size_of::<receive::Receive<'_>>()
        + mem::size_of::<state::State>();
    let align = mem::align_of::<State<'_>>();
    assert!(mem::size_of::<State<'_>>() == fields.div_ceil(align) * align);
};
