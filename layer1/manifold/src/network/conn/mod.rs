use dope_core::dope_sys::io::reactor::{
    complete::flags::Flow,
    event::{Report, kind},
};
use std::{
    mem::{align_of, size_of},
    task::Poll,
};

use dope_core::{
    driver::{
        self,
        life::Lifecycle,
        receive::{Absent, Registration, Stale},
        retained::flight::{self, cancel::Outcome},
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
                self.recv.exhaustion().settle_probe();
                result
            }
            Err(Absent) => {
                self.recv.exhaustion().cancel();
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

#[repr(u16)]
#[derive(Clone, Copy)]
enum Arm {
    Disarmed,
    Active,
    ResourcePending,
    ApplicationPending,
    BothPending,
    ResourceInflight,
    ApplicationInflight,
    BothInflight,
    ResumedInflight,
    Exhausted,
    ResourceExhausted,
    ApplicationExhausted,
    BothExhausted,
    BufferProbeReady,
    BufferProbeActive,
    BufferWaiting,
    BufferReady,
    CancelRejected,
}

pub(in crate::network::conn) enum Observation {
    Normal(Rearm),
    Probe(Rearm),
}

impl Observation {
    pub(in crate::network::conn) const fn rearm(&self) -> Rearm {
        match self {
            Self::Normal(rearm) | Self::Probe(rearm) => *rearm,
        }
    }

    pub(in crate::network::conn) const fn is_probe(&self) -> bool {
        match self {
            Self::Normal(Rearm::Idle | Rearm::Needed) => false,
            Self::Probe(Rearm::Idle | Rearm::Needed) => true,
        }
    }
}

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

pub(crate) enum Pause {
    Active,
    Exhausted,
}

impl Pause {
    pub(crate) const fn is_exhausted(&self) -> bool {
        matches!(self, Self::Exhausted)
    }
}

pub(in crate::network::conn) enum Start {
    Started,
    Busy,
}

impl Start {
    pub(in crate::network::conn) const fn is_started(&self) -> bool {
        matches!(self, Self::Started)
    }
}

/// Application pause persists across buffer recovery.
pub(crate) struct Receive<'d>(Arm, Option<flight::Flight<'d, kind::Recv>>, bool);

pub(crate) struct Exhaustion<'a>(&'a mut Arm);

pub(in crate::network::conn) struct Resume<'a>(&'a mut Arm);

impl<'d> Receive<'d> {
    fn new() -> Self {
        Self(Arm::Disarmed, None, false)
    }

    fn armed(&mut self, flight: flight::Flight<'d, kind::Recv>) {
        self.1 = Some(flight);
        self.0 = match self.0 {
            Arm::BufferProbeReady => Arm::BufferProbeActive,
            _ => Arm::Active,
        };
    }

    pub(crate) fn is_armed(&self) -> bool {
        self.1.is_some()
    }

    pub(in crate::network::conn) fn defer(&mut self) {
        if matches!(self.0, Arm::Disarmed) {
            self.0 = Arm::Exhausted;
        }
    }

    pub(in crate::network::conn) fn is_armable(&self, closing: bool) -> bool {
        matches!(
            self.0,
            Arm::Exhausted | Arm::BufferProbeReady | Arm::BufferWaiting | Arm::BufferReady
        ) && !closing
            && !self.2
    }

    pub(crate) fn is_paused(&self) -> bool {
        self.2
            || match self.0 {
                Arm::ResourcePending
                | Arm::ApplicationPending
                | Arm::BothPending
                | Arm::ResourceInflight
                | Arm::ApplicationInflight
                | Arm::BothInflight
                | Arm::ResourceExhausted
                | Arm::ApplicationExhausted
                | Arm::BothExhausted
                | Arm::CancelRejected => true,
                _ => false,
            }
    }

    pub(in crate::network::conn) const fn is_app_held(&self) -> bool {
        self.2
    }

    pub(crate) fn pause(&mut self) {
        self.0 = match self.0 {
            Arm::Active => Arm::ResourcePending,
            Arm::ApplicationPending => Arm::BothPending,
            Arm::ApplicationInflight => Arm::BothInflight,
            Arm::ResumedInflight => Arm::ResourceInflight,
            Arm::ApplicationExhausted => Arm::BothExhausted,
            Arm::Exhausted => Arm::ResourceExhausted,
            state => state,
        };
    }

    pub(crate) fn pause_app(&mut self) -> Pause {
        self.2 = true;
        let pause = match self.0 {
            Arm::Exhausted => Pause::Exhausted,
            _ => Pause::Active,
        };
        self.0 = match self.0 {
            Arm::Active => Arm::ApplicationPending,
            Arm::ResourcePending => Arm::BothPending,
            Arm::ResourceInflight => Arm::BothInflight,
            Arm::ResumedInflight => Arm::ApplicationInflight,
            Arm::ResourceExhausted => Arm::BothExhausted,
            Arm::Exhausted => Arm::ApplicationExhausted,
            state => state,
        };
        pause
    }

    fn cancelling(&self) -> Option<Arm> {
        match self.0 {
            Arm::ResourcePending => Some(Arm::ResourceInflight),
            Arm::ApplicationPending => Some(Arm::ApplicationInflight),
            Arm::BothPending => Some(Arm::BothInflight),
            _ => None,
        }
    }

    pub(crate) fn has_cancel(&self) -> bool {
        self.cancelling().is_some()
    }

    pub(in crate::network::conn) fn stop_pending(
        &mut self,
        driver: &mut Lifecycle<'d, impl Report<Event = crate::Reported>>,
    ) -> Option<Rearm> {
        let inflight = self.cancelling()?;
        let flight = self.1.as_mut()?;
        match flight.try_stop(driver.context()) {
            Ok(Outcome::Deferred) => return Some(Rearm::Needed),
            Ok(Outcome::Submitted | Outcome::Queued | Outcome::Completed) => self.0 = inflight,
            Err(ref cause) => {
                self.0 = Arm::CancelRejected;
                driver.rejected(cause);
            }
        }
        Some(Rearm::Idle)
    }

    pub(crate) fn exhaustion(&mut self) -> Exhaustion<'_> {
        Exhaustion(&mut self.0)
    }

    pub(crate) fn resume(&mut self, closing: bool) -> Option<Rearm> {
        let next = match self.0 {
            Arm::ResourcePending => Arm::Active,
            Arm::BothPending => Arm::ApplicationPending,
            Arm::ResourceInflight => Arm::ResumedInflight,
            Arm::BothInflight => Arm::ApplicationInflight,
            Arm::ResourceExhausted => Arm::Exhausted,
            Arm::BothExhausted => Arm::ApplicationExhausted,
            _ => return None,
        };
        self.0 = next;
        Some(Rearm::from_needed(self.is_armable(closing)))
    }

    pub(crate) fn resume_app(&mut self, closing: bool) -> Option<Rearm> {
        if !self.2 {
            return None;
        }
        self.2 = false;
        let next = match self.0 {
            Arm::ApplicationPending => Arm::Active,
            Arm::BothPending => Arm::ResourcePending,
            Arm::ApplicationInflight => Arm::ResumedInflight,
            Arm::BothInflight => Arm::ResourceInflight,
            Arm::ApplicationExhausted => Arm::Exhausted,
            Arm::BothExhausted => Arm::ResourceExhausted,
            _ => self.0,
        };
        self.0 = next;
        Some(Rearm::from_needed(self.is_armable(closing)))
    }

    fn observe(
        &mut self,
        target: route::Erased<'d, kind::Recv>,
        flow: Flow,
        closing: bool,
    ) -> Option<Observation> {
        if !self.1.as_ref().is_some_and(|flight| flight.matches(target)) {
            return None;
        }
        let probe = matches!(self.0, Arm::BufferProbeActive);
        let rearm = if flow == Flow::Last {
            self.0 = match self.0 {
                Arm::Disarmed | Arm::CancelRejected => Arm::Disarmed,
                Arm::Active | Arm::ResumedInflight | Arm::Exhausted => Arm::Exhausted,
                Arm::ResourcePending | Arm::ResourceInflight | Arm::ResourceExhausted => {
                    Arm::ResourceExhausted
                }
                Arm::ApplicationPending | Arm::ApplicationInflight | Arm::ApplicationExhausted => {
                    Arm::ApplicationExhausted
                }
                Arm::BothPending | Arm::BothInflight | Arm::BothExhausted => Arm::BothExhausted,
                Arm::BufferProbeActive | Arm::BufferWaiting => Arm::BufferWaiting,
                Arm::BufferProbeReady => Arm::BufferProbeReady,
                Arm::BufferReady => Arm::BufferReady,
            };
            self.1 = None;
            Rearm::from_needed(self.is_armable(closing))
        } else {
            Rearm::Idle
        };
        Some(if probe {
            Observation::Probe(rearm)
        } else {
            Observation::Normal(rearm)
        })
    }
}

impl Exhaustion<'_> {
    pub(in crate::network::conn) fn try_probe(&mut self) -> Start {
        if !matches!(*self.0, Arm::Exhausted) {
            return Start::Busy;
        }
        *self.0 = Arm::BufferProbeReady;
        Start::Started
    }

    pub(in crate::network::conn) fn pending(&mut self) {
        *self.0 = Arm::BufferWaiting;
    }

    pub(in crate::network::conn) fn has_waiter(&self) -> bool {
        matches!(
            *self.0,
            Arm::BufferProbeReady | Arm::BufferProbeActive | Arm::BufferWaiting | Arm::BufferReady
        )
    }

    pub(in crate::network::conn) fn bind(&mut self) -> Option<Resume<'_>> {
        matches!(*self.0, Arm::BufferWaiting | Arm::BufferReady).then_some(Resume(self.0))
    }

    pub(in crate::network::conn) fn try_resume(&mut self) -> Start {
        if !matches!(*self.0, Arm::BufferWaiting) {
            return Start::Busy;
        }
        *self.0 = Arm::BufferReady;
        Start::Started
    }

    pub(in crate::network::conn) fn settle_probe(&mut self) {
        *self.0 = match *self.0 {
            Arm::BufferProbeActive => Arm::Active,
            Arm::BufferWaiting => Arm::Exhausted,
            state => state,
        };
    }

    pub(crate) fn cancel(&mut self) {
        *self.0 = match *self.0 {
            Arm::BufferProbeActive => Arm::Active,
            Arm::BufferProbeReady | Arm::BufferWaiting | Arm::BufferReady => Arm::Exhausted,
            state => state,
        };
    }
}

impl Resume<'_> {
    pub(in crate::network::conn) fn commit(self) {
        *self.0 = Arm::BufferReady;
    }

    pub(in crate::network::conn) fn wait(self) {
        *self.0 = Arm::BufferWaiting;
    }

    pub(in crate::network::conn) fn cancel(self) {
        *self.0 = Arm::Exhausted;
    }
}

const _: () = {
    assert!(size_of::<Arm>() == size_of::<u16>());
    let fields = size_of::<Arm>() + size_of::<Option<flight::Flight<'_, kind::Recv>>>();
    let align = align_of::<Receive<'_>>();
    assert!(size_of::<Receive<'_>>() == fields.div_ceil(align) * align);
    assert!(size_of::<Exhaustion<'_>>() == size_of::<usize>());
    assert!(size_of::<Resume<'_>>() == size_of::<usize>());
};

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
