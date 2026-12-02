use std::mem;

use dope_core::{
    driver::{
        self,
        retained::flight::{self, cancel::Outcome},
        route,
    },
    io::event::batch::Flow,
};
use route::kind;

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
    #[cfg(target_os = "macos")]
    CancelRejected,
}

pub(in crate::network::connection) enum Observation {
    Normal(Rearm),
    Probe(Rearm),
}

impl Observation {
    pub(in crate::network::connection) const fn rearm(&self) -> Rearm {
        match self {
            Self::Normal(rearm) | Self::Probe(rearm) => *rearm,
        }
    }

    pub(in crate::network::connection) const fn is_probe(&self) -> bool {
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

pub(in crate::network::connection) enum Start {
    Started,
    Busy,
}

impl Start {
    pub(in crate::network::connection) const fn is_started(&self) -> bool {
        matches!(self, Self::Started)
    }
}

/// Application pause persists across buffer recovery.
pub(crate) struct Receive<'d>(Arm, Option<flight::Flight<'d, kind::Recv>>, bool);

pub(crate) struct Exhaustion<'a>(&'a mut Arm);

pub(in crate::network::connection) struct Resume<'a>(&'a mut Arm);

impl<'d> Receive<'d> {
    pub(super) fn new() -> Self {
        Self(Arm::Disarmed, None, false)
    }

    pub(super) fn armed(&mut self, flight: flight::Flight<'d, kind::Recv>) {
        self.1 = Some(flight);
        self.0 = match self.0 {
            Arm::BufferProbeReady => Arm::BufferProbeActive,
            _ => Arm::Active,
        };
    }

    pub(crate) fn is_armed(&self) -> bool {
        self.1.is_some()
    }

    pub(in crate::network::connection) fn defer(&mut self) {
        if matches!(self.0, Arm::Disarmed) {
            self.0 = Arm::Exhausted;
        }
    }

    pub(in crate::network::connection) fn is_armable(&self, closing: bool) -> bool {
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
                | Arm::BothExhausted => true,
                #[cfg(target_os = "macos")]
                Arm::CancelRejected => true,
                _ => false,
            }
    }

    pub(in crate::network::connection) const fn is_app_held(&self) -> bool {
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

    #[inline]
    pub(in crate::network::connection) fn stop_pending(
        &mut self,
        driver: &mut driver::life::Lifecycle<'d, impl dope_core::io::Report>,
    ) -> Option<Rearm> {
        let inflight = self.cancelling()?;
        let flight = self.1.as_mut()?;
        match flight.try_stop(driver.context()) {
            Ok(Outcome::Deferred) => return Some(Rearm::Needed),
            Ok(Outcome::Submitted | Outcome::Queued | Outcome::Completed) => self.0 = inflight,
            Err(cause) => match cause {
                #[cfg(target_os = "macos")]
                cause => {
                    self.0 = Arm::CancelRejected;
                    driver.rejected(cause);
                }
            },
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

    pub(super) fn observe(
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
                Arm::Disarmed => Arm::Disarmed,
                #[cfg(target_os = "macos")]
                Arm::CancelRejected => Arm::Disarmed,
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
    pub(in crate::network::connection) fn try_probe(&mut self) -> Start {
        if !matches!(*self.0, Arm::Exhausted) {
            return Start::Busy;
        }
        *self.0 = Arm::BufferProbeReady;
        Start::Started
    }

    pub(in crate::network::connection) fn pending(&mut self) {
        *self.0 = Arm::BufferWaiting;
    }

    pub(in crate::network::connection) fn has_waiter(&self) -> bool {
        matches!(
            *self.0,
            Arm::BufferProbeReady | Arm::BufferProbeActive | Arm::BufferWaiting | Arm::BufferReady
        )
    }

    pub(in crate::network::connection) fn bind(&mut self) -> Option<Resume<'_>> {
        matches!(*self.0, Arm::BufferWaiting | Arm::BufferReady).then_some(Resume(self.0))
    }

    pub(in crate::network::connection) fn try_resume(&mut self) -> Start {
        if !matches!(*self.0, Arm::BufferWaiting) {
            return Start::Busy;
        }
        *self.0 = Arm::BufferReady;
        Start::Started
    }

    pub(in crate::network::connection) fn settle_probe(&mut self) {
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
    pub(in crate::network::connection) fn commit(self) {
        *self.0 = Arm::BufferReady;
    }

    pub(in crate::network::connection) fn wait(self) {
        *self.0 = Arm::BufferWaiting;
    }

    pub(in crate::network::connection) fn cancel(self) {
        *self.0 = Arm::Exhausted;
    }
}

const _: () = {
    assert!(mem::size_of::<Arm>() == mem::size_of::<u16>());
    let fields = mem::size_of::<Arm>() + mem::size_of::<Option<flight::Flight<'_, kind::Recv>>>();
    let align = mem::align_of::<Receive<'_>>();
    assert!(mem::size_of::<Receive<'_>>() == fields.div_ceil(align) * align);
    assert!(mem::size_of::<Exhaustion<'_>>() == mem::size_of::<usize>());
    assert!(mem::size_of::<Resume<'_>>() == mem::size_of::<usize>());
};
