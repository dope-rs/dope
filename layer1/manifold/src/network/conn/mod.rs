use dope_core::dope_sys::io::reactor::event::kind;
use std::{
    mem::{align_of, size_of},
    task::Poll,
};

use crate::Setup;
use dope_core::{
    driver::{
        self,
        receive::{Absent, Registration, Stale},
        retained::flight,
        route::{self, Identity},
    },
    io::{socket, transfer},
};
use egress::credit;
use o3::depot::arena::{linked::row, slab::sibling};
use o3::mem::{
    self,
    slot::{Tagged, Vacant},
};
use std::mem::MaybeUninit;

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
pub mod setup;
pub mod slot;
pub mod state;

type Columns<'d, B, K, D, O> = sibling::Table<
    row::Slab<
        'd,
        B,
        MaybeUninit<K>,
        transfer::NonZero,
        <credit::Ready<'d> as credit::Access<'d>>::Book,
        D,
    >,
    Box<[O]>,
>;

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
#[repr(u8)]
pub enum Cause {
    PeerEof = 1,
    PeerReset,
    Transport,
    Wire,
    Handler,
    Application,
    Egress,
    Capacity,
    Timeout,
    Protocol,
    Drain,
    Setup,
}

impl Cause {
    const ALL: [Self; 12] = [
        Self::PeerEof,
        Self::PeerReset,
        Self::Transport,
        Self::Wire,
        Self::Handler,
        Self::Application,
        Self::Egress,
        Self::Capacity,
        Self::Timeout,
        Self::Protocol,
        Self::Drain,
        Self::Setup,
    ];
    const IMMEDIATE: u8 = 1 << 7;

    pub(crate) const fn transport(error: dope_core::Errno) -> Self {
        if error.is_reset() || error.is_pipe() {
            Self::PeerReset
        } else {
            Self::Transport
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
#[repr(u8)]
pub enum Stated {
    Handler = Cause::Handler as u8,
    Application = Cause::Application as u8,
    Egress = Cause::Egress as u8,
    Capacity = Cause::Capacity as u8,
    Timeout = Cause::Timeout as u8,
    Protocol = Cause::Protocol as u8,
    Drain = Cause::Drain as u8,
}

impl From<Stated> for Cause {
    fn from(stated: Stated) -> Self {
        match stated {
            Stated::Handler => Self::Handler,
            Stated::Application => Self::Application,
            Stated::Egress => Self::Egress,
            Stated::Capacity => Self::Capacity,
            Stated::Timeout => Self::Timeout,
            Stated::Protocol => Self::Protocol,
            Stated::Drain => Self::Drain,
        }
    }
}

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
    pub(crate) lifecycle: state::Lifecycle,
    pub(crate) active: mem::raw::Storage<Active<'d>>,
    pub(crate) discard: D::State,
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

    pub fn is_discarded(&self) -> bool {
        self.lifecycle.close.is_discarded()
    }

    pub fn is_draining(&self) -> bool {
        self.lifecycle.is_draining()
    }

    /// Marks this connection's lifecycle as closing.
    pub fn close(&self, cause: Cause) -> Cause {
        self.lifecycle.close(cause)
    }

    pub fn cause(&self) -> Option<Cause> {
        self.lifecycle.cause()
    }

    pub(in crate::network::conn) fn settle_probe(
        &mut self,
        native: &impl setup::Native<'d>,
    ) -> Result<(), Stale> {
        let result = match Registration::try_acquire(native.receiver()) {
            Ok(reg) => reg.cancel(),
            Err(Absent) => Ok(()),
        };
        self.recv.arm.settled();
        result
    }

    fn new() -> Self {
        Self {
            recv: Receive::new(),
            lifecycle: state::Lifecycle::new(),
            active: mem::raw::Storage::new(()),
            discard: D::STATE,
        }
    }
}

const _: () = {
    let native = size_of::<Receive<'_>>()
        + size_of::<state::Lifecycle>()
        + size_of::<mem::raw::Storage<Active<'_>>>();
    let disabled = native + size_of::<<mode::Disabled as discard::Policy>::State>();
    let align = align_of::<Duplex<'_>>();
    assert!(size_of::<Duplex<'_>>() == disabled.div_ceil(align) * align);

    let enabled = native + size_of::<<mode::Enabled as discard::Policy>::State>();
    let align = align_of::<Duplex<'_, mode::Enabled>>();
    assert!(size_of::<Duplex<'_, mode::Enabled>>() == enabled.div_ceil(align) * align);
};

#[derive(Clone, Copy)]
pub enum Rearm {
    Idle,
    Needed,
}

impl Rearm {
    pub(in crate::network) const fn from_needed(needed: bool) -> Self {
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

pub(crate) enum Inflight {
    Data {
        bytes: transfer::NonZero,
        source: Source,
    },
    Shutdown,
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

type Submission<'a, 's, 'd> = (Vacant<'a, Active<'d>, (), Tagged>, &'s mut state::Lifecycle);

fn send_input<'input, 'w, 'd, ID, W, I, F>(
    entry: Submission<'_, '_, 'd>,
    (fd, slots, target): (&F, &flight::raw::Slots<'d, ID>, route::Target<'d, ID>),
    source: Source,
    (wire, storage): (&mut W::Connection<'w, ID>, &mut W::SendStorage<'w>),
    end: terminal::Send<'_, 'd, terminal::Error<'w, W>, F::Receiver>,
    input: I,
    driver: driver::Sender<'_, 'd>,
) -> Handoff<<W::SendStorage<'w> as Proof>::Credit>
where
    'd: 'w + 'input,
    ID: Identity + 'w,
    F: socket::raw::Endpoint<'d>,
    W: wire::Spec + 'w,
    I: send::Source<'input>,
{
    use pool::send::sealed;

    let mut plain = input.input();
    let result = match W::encode::<ID, I>(wire, storage, &mut plain) {
        Poll::Pending => {
            entry.1.wait_send::<W>(true);
            return Handoff::empty(Progress::Idle);
        }
        Poll::Ready(result) => result,
    };
    let credit = W::SendStorage::<'w>::consumed(&plain);
    let direct = W::SendStorage::<'w>::RETAINS_DIRECT_INPUT;
    let buffered = if direct { None } else { storage.output() };
    let progress = if let Err(cause) = result {
        end.terminal(terminal::Terminal::Failed(cause));
        if direct {
            sealed::publish::<W, true, ID>(entry, fd, slots, target, source, Some(input), driver)
        } else {
            sealed::publish::<W, true, ID>(entry, fd, slots, target, source, buffered, driver)
        }
    } else if direct {
        sealed::publish::<W, false, ID>(entry, fd, slots, target, source, Some(input), driver)
    } else {
        sealed::publish::<W, false, ID>(entry, fd, slots, target, source, buffered, driver)
    };
    Handoff { progress, credit }
}

fn send_buffered<'w, 'd, ID: Identity, W: wire::Spec + 'w, const CLOSE: bool>(
    entry: Submission<'_, '_, 'd>,
    fd: &impl socket::raw::Endpoint<'d>,
    slots: &flight::raw::Slots<'d, ID>,
    target: route::Target<'d, ID>,
    source: Source,
    storage: &W::SendStorage<'w>,
    driver: &mut driver::Local<'d>,
) -> Progress
where
    'd: 'w,
{
    use pool::send::sealed;
    let output = if W::SendStorage::<'w>::RETAINS_DIRECT_INPUT {
        None
    } else {
        storage.view().nonempty()
    };
    sealed::publish::<W, CLOSE, _>(entry, fd, slots, target, source, output, driver.into())
}

const _: () = {
    assert!(size_of::<Inflight>() == size_of::<u64>());
    assert!(size_of::<mem::raw::Storage<Active<'static>>>() == size_of::<Active<'static>>());
};
