use crate::network::conn::Cause;
use crate::network::conn::setup::Native;
use crate::network::listener::sealed::Arena;
use crate::network::{
    conn::pool::pending,
    listener::{
        self,
        conn::{Egress, Spec},
        writer::{memory::WRITE_BUF_CAP, state, timers::Schedule},
    },
    wire,
};
use dope_core::driver::{self, route::Identity, schedule::app};
use std::ops::ControlFlow;

pub mod body;
pub mod error;
mod sealed;

pub(in crate::network::listener) use sealed::Pair;
pub(super) use sealed::Writer;
pub use sealed::{staged::Staged, turn::Turn};

pub const HEADER_CAPACITY: usize = WRITE_BUF_CAP;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub enum Deferred {
    Turn,
    Capacity,
    OrderedDrain,
}

#[derive(Clone, Copy)]
#[repr(u8)]
pub enum End {
    Open,
    Shutdown,
    Close,
}

pub(in crate::network::listener) struct Context<'turn, 'a, 'w, 'd: 'w, X: Spec<'d>> {
    pub(in crate::network::listener) source:
        &'a mut crate::Control<'w, 'd, X::Id, X::Wire, X::Native>,
    pub(in crate::network::listener) slots: &'a crate::Flights<'d, X::Id>,
    pub(in crate::network::listener) pending: &'a pending::Handle<'turn, 'd, X::Id>,
    pub(in crate::network::listener) state: &'a mut state::State<'d, X::Id, X::Body, X::Tag>,
    pub(in crate::network::listener) writes: &'a mut Arena<'d, X::Id, X::Body, X::Tag, X::Native>,
    queue: &'a listener::Queue<'turn, 'd, X::Id, X::Body, X::Tag, X::Mode>,
    pub(in crate::network::listener) schedule: &'a mut Schedule<'d, X::Id>,
    pub(in crate::network::listener) driver: &'a mut driver::Local<'d>,
}

type Parts<'turn, 'a, 'w, 'd, X> = (
    Context<'turn, 'a, 'w, 'd, X>,
    &'a mut state::Homes<'d, <X as Spec<'d>>::Id, <X as Spec<'d>>::Body, <X as Spec<'d>>::Tag>,
);

impl<'turn, 'a, 'w, 'd, X: Spec<'d>> Context<'turn, 'a, 'w, 'd, X> {
    fn split(
        egress: &'a mut Egress<'turn, 'w, 'd, X>,
        schedule: &'a mut Schedule<'d, X::Id>,
        driver: &'a mut driver::Local<'d>,
    ) -> Parts<'turn, 'a, 'w, 'd, X> {
        let native = &mut egress.native;
        let send = &mut native.state.send;
        (
            Self {
                source: native.source,
                slots: native.slots,
                pending: &native.pending,
                state: &mut send.state,
                writes: egress.writes,
                queue: &egress.queue,
                schedule,
                driver,
            },
            &mut send.homes,
        )
    }

    pub(in crate::network::listener) fn commit(
        &mut self,
        work: app::Lease<'turn, 'd>,
        end: End,
        next: ControlFlow<()>,
    ) {
        let _permit = work.commit();
        end.apply(self.source);
        if next.is_continue() {
            self.pending.wake();
        }
    }
}

impl End {
    pub(in crate::network::listener) fn apply<'d, ID: Identity, W: wire::Spec>(
        self,
        source: &mut crate::Control<'_, 'd, ID, W, impl Native<'d>>,
    ) {
        let (_, (_, fields)) = source;
        match self {
            Self::Open => {}
            Self::Shutdown => fields.shutdown(),
            Self::Close => fields.close_after(Cause::Handler),
        }
    }
}
