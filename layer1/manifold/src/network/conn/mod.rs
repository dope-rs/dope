use dope_core::dope_sys::io::reactor::event::kind;
use std::{
    mem::{align_of, size_of},
    task::Poll,
};

use dope_core::{
    driver::{
        self,
        receive::{Absent, Registration, Stale},
        retained::flight,
        route::{self, Identity},
        schedule::ready,
    },
    io::{fd::handles, socket::pending, transfer},
};
use o3::mem;

use crate::network::wire::{
    self,
    receive::{discard, mode},
    send, terminal,
};
use send::{Store as _, reclaim::Proof};
use slot::transmit::outcome::{Handoff, Progress};

pub mod egress;
pub mod event;
pub mod identity;
pub mod oneshot;
pub mod pool;
use slot::recv::Receive;
pub(crate) mod setup;
pub mod slot;
pub(crate) mod state;

type Setup<'d> = setup::Setup<
    handles::Creation<'d>,
    handles::Descriptor<'d>,
    pending::raw::Owner<'d, kind::Tuning>,
    pending::raw::Owner<'d, kind::Connect, ()>,
>;

/// Bytes proven to fit in the exact plain view handed to the wire.
#[derive(Clone, Copy, PartialEq, Eq)]
#[repr(transparent)]
pub struct Consumed(transfer::Len);

impl Consumed {
    pub const fn into_len(self) -> transfer::Len {
        self.0
    }

    pub(crate) const fn proven(amount: transfer::Len) -> Self {
        Self(amount)
    }
}

const _: () = assert!(size_of::<Consumed>() == size_of::<transfer::Len>());

pub struct Duplex<'d, D: discard::Policy = mode::Disabled> {
    pub(crate) recv: Receive<'d>,
    pub(crate) lifecycle: state::State,
    pub(crate) active: mem::raw::Storage<Active<'d>>,
    pub(crate) discard: D::State,
    pub(crate) establish: Setup<'d>,
}

impl<'d, D: discard::Policy> Duplex<'d, D> {
    pub fn is_closing(&self) -> bool {
        self.lifecycle.is_closing()
    }

    /// Retains application ownership until the native close owner releases it.
    pub fn has_owner(&self) -> bool {
        matches!(self.lifecycle.close.owner, state::Ownership::Held)
    }

    /// Reports a receive continuation still owned by the application.
    pub const fn is_app_held(&self) -> bool {
        self.recv.is_app_held()
    }

    pub fn is_connected(&self) -> bool {
        self.establish.established().is_some()
    }

    pub fn is_discarded(&self) -> bool {
        self.lifecycle.close.is_discarded()
    }

    pub fn is_draining(&self) -> bool {
        self.lifecycle.is_draining()
    }

    /// Returns the generation-checked readiness target for this connection.
    /// It retains the driver lifetime and becomes a no-op once its ready slot
    /// is released.
    pub fn wake_target(&self) -> ready::Target<'d> {
        self.ready_handle().target()
    }

    /// Marks this connection's lifecycle as closing.
    pub fn close(&self) {
        self.lifecycle.close();
    }

    pub(in crate::network::conn) fn settle_probe(&mut self) -> Result<(), Stale> {
        match Registration::try_acquire(self.ready_handle().target()) {
            Ok(reg) => {
                let result = reg.cancel();
                self.recv.arm.settled();
                result
            }
            Err(Absent) => {
                self.recv.arm.cancel();
                Ok(())
            }
        }
    }

    pub(in crate::network::conn) fn new(setup: Setup<'d>) -> Self {
        Self {
            recv: Receive::new(),
            lifecycle: state::State::new(),
            active: mem::raw::Storage::new(()),
            discard: D::STATE,
            establish: setup,
        }
    }

    pub(in crate::network::conn) fn fd(&self) -> Option<&handles::Descriptor<'d>> {
        self.establish.fd()
    }

    pub(crate) fn ready_handle(&self) -> ready::Handle<'d> {
        self.establish.ready_handle()
    }
}

const _: () = {
    let setup = size_of::<Setup<'_>>();
    let native = size_of::<Receive<'_>>()
        + size_of::<state::State>()
        + size_of::<mem::raw::Storage<Active<'_>>>();
    let disabled = native + size_of::<<mode::Disabled as discard::Policy>::State>() + setup;
    let align = align_of::<Duplex<'_>>();
    assert!(size_of::<Duplex<'_>>() == disabled.div_ceil(align) * align);

    let enabled = native + size_of::<<mode::Enabled as discard::Policy>::State>() + setup;
    let align = align_of::<Duplex<'_, mode::Enabled>>();
    assert!(size_of::<Duplex<'_, mode::Enabled>>() == enabled.div_ceil(align) * align);
};

#[derive(Clone, Copy)]
pub(crate) enum Rearm {
    Idle,
    Needed,
}

impl Rearm {
    const fn from_needed(needed: bool) -> Self {
        if needed { Self::Needed } else { Self::Idle }
    }

    pub(crate) const fn is_needed(self) -> bool {
        matches!(self, Self::Needed)
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub(crate) enum Source {
    Direct,
    Queued,
    Terminal,
}

pub(crate) struct Data {
    bytes: transfer::NonZero,
    source: Source,
}

pub(crate) enum Inflight {
    Data(Data),
    Shutdown,
}

impl Inflight {
    pub(in crate::network::conn) fn source(&self) -> Option<Source> {
        match self {
            Self::Data(data) => Some(data.source),
            Self::Shutdown => None,
        }
    }
}

pub(crate) struct Active<'d> {
    inflight: Inflight,
    flight: flight::Flight<'d, kind::Send>,
}

impl<'d> Active<'d> {
    pub(crate) fn matches(
        &self,
        target: route::Erased<'d, kind::Send, impl route::Selection>,
    ) -> bool {
        self.flight.matches(target)
    }

    pub(crate) fn retire(self) -> Inflight {
        self.inflight
    }
}

struct Submission<'a, 'd, ID: Identity> {
    active: mem::raw::Vacant<'a, Active<'d>>,
    state: &'a mut state::State,
    fd: &'a handles::Descriptor<'d>,
    slots: &'a flight::raw::Slots<'d, ID>,
    target: route::Target<'d, ID>,
    source: Source,
}

impl<'d, ID: Identity> Submission<'_, 'd, ID> {
    fn input<'input, 'w, W, I>(
        self,
        wire: &mut W::Connection<'w, ID>,
        storage: &mut W::SendStorage<'w>,
        end: terminal::Send<'_, 'd, terminal::Error<'w, W>>,
        input: I,
        driver: &mut driver::Local<'d>,
    ) -> Handoff<<W::SendStorage<'w> as Proof>::Credit>
    where
        'd: 'w + 'input,
        ID: 'w,
        W: wire::Spec + 'w,
        I: send::Source<'input>,
    {
        let mut plain = input.input();
        let result = match W::encode::<ID, I>(wire, storage, &mut plain) {
            Poll::Pending => {
                self.state.wait_send(true);
                return Handoff::blocked();
            }
            Poll::Ready(result) => result,
        };
        let credit = W::SendStorage::<'w>::consumed(&plain);
        let progress = match result {
            Ok(()) => self.encoded::<W, I, false>(input, storage, driver),
            Err(cause) => {
                end.terminal(terminal::Terminal::Failed(cause));
                self.encoded::<W, I, true>(input, storage, driver)
            }
        };
        Handoff { progress, credit }
    }

    fn encoded<'input, 'w, W: wire::Spec + 'w, I: send::Source<'input>, const CLOSE: bool>(
        self,
        input: I,
        storage: &W::SendStorage<'w>,
        driver: &mut driver::Local<'d>,
    ) -> Progress
    where
        'd: 'w + 'input,
    {
        use pool::send;
        if W::SendStorage::<'w>::RETAINS_DIRECT_INPUT {
            send::raw::publish::<CLOSE, _>(self, input, driver)
        } else {
            send::raw::publish::<CLOSE, _>(self, transfer::View::prefix(storage.as_slice()), driver)
        }
    }

    fn buffered<'w, W: wire::Spec + 'w, const CLOSE: bool>(
        self,
        storage: &W::SendStorage<'w>,
        driver: &mut driver::Local<'d>,
    ) -> Progress
    where
        'd: 'w,
    {
        use pool::send;
        if W::SendStorage::<'w>::RETAINS_DIRECT_INPUT {
            self.state.idle::<CLOSE>()
        } else {
            send::raw::publish::<CLOSE, _>(self, transfer::View::prefix(storage.as_slice()), driver)
        }
    }
}

const _: () = {
    assert!(size_of::<Inflight>() == size_of::<u64>());
    assert!(size_of::<mem::raw::Storage<Active<'static>>>() == size_of::<Active<'static>>());
};
