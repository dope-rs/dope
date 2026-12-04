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
    io::{fd::handles, transfer},
};
use o3::mem;

use crate::network::wire::{
    self,
    receive::{discard, mode},
    send, terminal,
};
use send::Store as _;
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
    pub(crate) establish: setup::Setup<'d>,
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

    pub(in crate::network::conn) fn new(setup: setup::Setup<'d>) -> Self {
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
    let setup = size_of::<setup::Setup<'_>>();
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

    fn input<'input, 'w, ID, W, I>(
        active: mem::raw::Vacant<'_, Active<'d>>,
        state: &mut state::State,
        wire: &mut W::Connection<'w, ID>,
        storage: &mut W::SendStorage<'w>,
        end: terminal::Send<'_, 'd, terminal::Error<'w, W>>,
        fd: &handles::Descriptor<'d>,
        slots: &flight::raw::Slots<'d, ID>,
        driver: &mut driver::Local<'d>,
        target: route::Target<'d, ID>,
        source: Source,
        input: I,
    ) -> Handoff<W::Reclaim>
    where
        'd: 'w + 'input,
        ID: Identity + 'w,
        W: wire::Spec + 'w,
        I: send::Source<'input>,
    {
        use send::reclaim::Policy as _;
        let mut plain = input.input();
        let result = match W::encode::<ID, I>(wire, storage, &mut plain) {
            Poll::Pending => {
                state.wait_send(true);
                return Handoff {
                    progress: Progress::Idle,
                    credit: W::Reclaim::empty(),
                };
            }
            Poll::Ready(result) => result,
        };
        if W::Reclaim::RETAINS_DIRECT_INPUT {
            let progress = match result {
                Ok(()) => Self::publish::<_, _, false>(
                    active, state, source, fd, slots, driver, target, input,
                ),
                Err(cause) => {
                    end.terminal(terminal::Terminal::Failed(cause));
                    Self::publish::<_, _, true>(
                        active, state, source, fd, slots, driver, target, input,
                    )
                }
            };
            return Handoff {
                progress,
                credit: W::Reclaim::empty(),
            };
        }
        let credit = W::Reclaim::consumed(plain.consumed());
        let progress = match result {
            Ok(()) => Self::publish::<_, _, false>(
                active,
                state,
                source,
                fd,
                slots,
                driver,
                target,
                transfer::View::prefix(storage.as_slice()),
            ),
            Err(cause) => {
                end.terminal(terminal::Terminal::Failed(cause));
                Self::publish::<_, _, true>(
                    active,
                    state,
                    source,
                    fd,
                    slots,
                    driver,
                    target,
                    transfer::View::prefix(storage.as_slice()),
                )
            }
        };
        Handoff { progress, credit }
    }

    fn publish<'input, ID, B, const CLOSE: bool>(
        active: mem::raw::Vacant<'_, Active<'d>>,
        state: &mut state::State,
        source: Source,
        fd: &handles::Descriptor<'d>,
        slots: &flight::raw::Slots<'d, ID>,
        driver: &mut driver::Local<'d>,
        target: route::Target<'d, ID>,
        payload: B,
    ) -> Progress
    where
        'd: 'input,
        ID: Identity,
        B: send::raw::Payload<'input>,
    {
        state.wait_send(false);
        // SAFETY: the installed pool retains wire and queue storage; direct callers
        // additionally establish the original source graph's retention contract.
        let progress =
            match unsafe { send::raw::Payload::submit(payload, fd, target, slots, driver) } {
                Ok(Some(send::Submitted { bytes, flight })) => {
                    active.insert(Self {
                        inflight: Inflight::Data(Data { bytes, source }),
                        flight,
                    });
                    Progress::Submitted
                }
                Ok(None) => {
                    if CLOSE {
                        Progress::Ended
                    } else {
                        Progress::Idle
                    }
                }
                Err(error) => return Progress::Rejected(error),
            };
        if CLOSE {
            state.close();
        }
        progress
    }
}

const _: () = {
    assert!(size_of::<Inflight>() == size_of::<u64>());
    assert!(size_of::<mem::raw::Storage<Active<'static>>>() == size_of::<Active<'static>>());
};
