use crate::network::conn::Rearm;
use dope_core::dope_sys::engine::admit;
use dope_core::{
    dope_sys::io::reactor::{
        complete::flags::Flow,
        event::{Report, kind},
    },
    driver::{
        life::Lifecycle,
        receive::{Registration, Target},
        retained::flight,
        route,
    },
};
use std::mem::{align_of, size_of};

mod capture;

pub(crate) use capture::Capture;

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

pub(in crate::network::conn) struct Observation {
    pub(in crate::network::conn) rearm: Rearm,
    pub(in crate::network::conn) probe: bool,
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

/// Application pause persists across buffer recovery.
pub(crate) struct Receive<'d> {
    pub(crate) arm: Arming,
    flight: Option<flight::Flight<'d, kind::Recv>>,
    app_held: bool,
}

#[repr(transparent)]
pub(crate) struct Arming {
    state: Arm,
}

pub(in crate::network::conn) struct Resume<'a>(&'a mut Arm);

impl<'d> Receive<'d> {
    pub(in crate::network::conn) fn new() -> Self {
        Self {
            arm: Arming {
                state: Arm::Disarmed,
            },
            flight: None,
            app_held: false,
        }
    }

    pub(in crate::network::conn) fn armed(&mut self, flight: flight::Flight<'d, kind::Recv>) {
        self.flight = Some(flight);
        self.arm.state = match self.arm.state {
            Arm::BufferProbeReady => Arm::BufferProbeActive,
            _ => Arm::Active,
        };
    }

    pub(crate) fn is_armed(&self) -> bool {
        self.flight.is_some()
    }

    pub(in crate::network::conn) fn defer(&mut self) {
        if matches!(self.arm.state, Arm::Disarmed) {
            self.arm.state = Arm::Exhausted;
        }
    }

    pub(in crate::network::conn) fn is_armable(&self, closing: bool) -> bool {
        matches!(
            self.arm.state,
            Arm::Exhausted | Arm::BufferProbeReady | Arm::BufferWaiting | Arm::BufferReady
        ) && !closing
            && !self.app_held
    }

    pub(crate) fn is_paused(&self) -> bool {
        self.app_held
            || matches!(
                self.arm.state,
                Arm::ResourcePending
                    | Arm::ApplicationPending
                    | Arm::BothPending
                    | Arm::ResourceInflight
                    | Arm::ApplicationInflight
                    | Arm::BothInflight
                    | Arm::ResourceExhausted
                    | Arm::ApplicationExhausted
                    | Arm::BothExhausted
                    | Arm::CancelRejected
            )
    }

    pub(in crate::network::conn) const fn is_app_held(&self) -> bool {
        self.app_held
    }

    pub(crate) fn pause(&mut self) {
        self.arm.state = match self.arm.state {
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
        self.app_held = true;
        let pause = match self.arm.state {
            Arm::Exhausted => Pause::Exhausted,
            _ => Pause::Active,
        };
        self.arm.state = match self.arm.state {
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
        match self.arm.state {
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
        let flight = self.flight.as_mut()?;
        match flight.try_cancel(driver.context()) {
            Err(admit::Error::Full(_)) => return Some(Rearm::Needed),
            Ok(_) => self.arm.state = inflight,
            Err(admit::Error::Rejected(ref cause)) => {
                self.arm.state = Arm::CancelRejected;
                driver.rejected(cause);
            }
        }
        Some(Rearm::Idle)
    }

    pub(crate) fn resume(&mut self, closing: bool) -> Option<Rearm> {
        let next = match self.arm.state {
            Arm::ResourcePending => Arm::Active,
            Arm::BothPending => Arm::ApplicationPending,
            Arm::ResourceInflight => Arm::ResumedInflight,
            Arm::BothInflight => Arm::ApplicationInflight,
            Arm::ResourceExhausted => Arm::Exhausted,
            Arm::BothExhausted => Arm::ApplicationExhausted,
            _ => return None,
        };
        self.arm.state = next;
        Some(Rearm::from_needed(self.is_armable(closing)))
    }

    pub(crate) fn resume_app(&mut self, closing: bool) -> Option<Rearm> {
        if !self.app_held {
            return None;
        }
        self.app_held = false;
        let next = match self.arm.state {
            Arm::ApplicationPending => Arm::Active,
            Arm::BothPending => Arm::ResourcePending,
            Arm::ApplicationInflight => Arm::ResumedInflight,
            Arm::BothInflight => Arm::ResourceInflight,
            Arm::ApplicationExhausted => Arm::Exhausted,
            Arm::BothExhausted => Arm::ResourceExhausted,
            _ => self.arm.state,
        };
        self.arm.state = next;
        Some(Rearm::from_needed(self.is_armable(closing)))
    }

    pub(in crate::network::conn) fn observe(
        &mut self,
        target: route::Erased<'d, kind::Recv>,
        flow: Flow,
        closing: bool,
    ) -> Option<Observation> {
        if !self
            .flight
            .as_ref()
            .is_some_and(|flight| flight.matches(target))
        {
            return None;
        }
        let probe = matches!(self.arm.state, Arm::BufferProbeActive);
        let rearm = if flow == Flow::Last {
            self.arm.state = match self.arm.state {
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
            self.flight = None;
            Rearm::from_needed(self.is_armable(closing))
        } else {
            Rearm::Idle
        };
        Some(Observation { rearm, probe })
    }
}

impl Arming {
    pub(in crate::network::conn) fn probe(&mut self) -> Rearm {
        if !matches!(self.state, Arm::Exhausted) {
            return Rearm::Idle;
        }
        self.state = Arm::BufferProbeReady;
        Rearm::Needed
    }

    pub(in crate::network::conn) fn wait(&mut self) {
        self.state = Arm::BufferWaiting;
    }

    pub(in crate::network::conn) fn has_waiter(&self) -> bool {
        matches!(
            self.state,
            Arm::BufferProbeReady | Arm::BufferProbeActive | Arm::BufferWaiting | Arm::BufferReady
        )
    }

    pub(in crate::network::conn) fn resume(&mut self) -> Option<Resume<'_>> {
        matches!(self.state, Arm::BufferWaiting | Arm::BufferReady)
            .then_some(Resume(&mut self.state))
    }

    pub(in crate::network::conn) fn returned(&mut self) -> Rearm {
        if !matches!(self.state, Arm::BufferWaiting) {
            return Rearm::Idle;
        }
        self.state = Arm::BufferReady;
        Rearm::Needed
    }

    pub(in crate::network::conn) fn settled(&mut self) {
        self.state = match self.state {
            Arm::BufferProbeActive => Arm::Active,
            Arm::BufferWaiting => Arm::Exhausted,
            state => state,
        };
    }

    pub(crate) fn clear<'d>(&mut self, receiver: impl Target<'d>) {
        self.state = match self.state {
            Arm::BufferProbeActive => Arm::Active,
            Arm::BufferProbeReady | Arm::BufferWaiting | Arm::BufferReady => Arm::Exhausted,
            _ => return,
        };
        Registration::clear(receiver);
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
    assert!(size_of::<Resume<'_>>() == size_of::<usize>());
};
