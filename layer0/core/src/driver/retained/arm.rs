use dope_sys::io::reactor::{
    complete::flags::Flow,
    event::{Report, kind},
};
use dope_sys::io::socket::addr;
use o3::base::num::Epoch;
use std::{mem, ops::ControlFlow};

use crate::{
    driver::{
        self,
        life::{self, finish},
        result,
        retained::{self, flight},
        route::{self, indices},
    },
    io::fd::handles,
};
use dope_sys::engine::admit;

#[must_use]
#[derive(Clone, Copy, Eq, PartialEq)]
pub enum Disposition {
    Deliver,
    Discard,
    Probe,
    Retiring,
}

#[must_use]
#[derive(Clone, Copy, Eq, PartialEq)]
pub enum Submission {
    Armed,
    Deferred,
    /// Admission stopped permanently without submitting a native operation.
    Failed(result::SubmitError),
}

#[derive(Clone, Copy, Eq, PartialEq)]
pub enum Resume {
    Resumed,
    Unchanged,
}

#[must_use]
pub struct Arming<'a, 'd, Tag: route::Tag> {
    pub(crate) state: &'a mut State<'d, Tag>,
}

impl<'d, Tag: route::Tag> Arming<'_, 'd, Tag> {
    pub fn accept<B: Copy + 'd>(
        self,
        driver: &mut driver::Local<'d>,
        slots: &flight::raw::Slots<'d, Tag, B>,
        fd: &handles::Descriptor<'d>,
    ) -> Submission
    where
        Tag: route::Tag<Class = kind::Accept>,
    {
        if !matches!(
            retained::accept::Readiness::from(driver.driver_ref()),
            retained::accept::Readiness::Ready
        ) {
            return Submission::Deferred;
        }
        let flight = slots.accept(&mut *driver, fd, self.state.operation());
        self.state.apply(flight)
    }

    pub fn recv(
        self,
        driver: &mut driver::Local<'d>,
        slots: &flight::raw::Slots<'d, Tag>,
        fd: &handles::Datagram<'d>,
    ) -> Submission
    where
        Tag: route::Tag<Class = kind::Recv>,
    {
        let flight = slots.recv_dgram(&mut *driver, fd, self.state.operation());
        self.state.apply(flight)
    }
}

const _: () = {
    type Route = route::KeyTag<1, kind::Recv>;
    assert!(mem::size_of::<Arming<'static, 'static, Route>>() == mem::size_of::<usize>());
    assert!(mem::size_of::<Submission>() == mem::size_of::<result::SubmitError>());
};

#[derive(Clone, Copy, Eq, PartialEq)]
enum Vacant {
    Ready,
    Deferred,
    Idle,
    Waiting,
    ProbeDeferred,
}

#[derive(Clone, Copy, Eq, PartialEq)]
enum Active {
    Armed,
    Probing,
    CancelDeferred,
    Cancelling,
}

impl Active {
    fn outcome(self) -> (Vacant, Disposition) {
        match self {
            Self::Armed => (Vacant::Ready, Disposition::Deliver),
            Self::Probing => (Vacant::Ready, Disposition::Probe),
            Self::CancelDeferred | Self::Cancelling => (Vacant::Idle, Disposition::Retiring),
        }
    }
}

/// Only an active phase owns a retained flight.
#[repr(u8)]
enum Phase<F> {
    Vacant(Vacant, indices::SlotIndex),
    Active(Active, indices::SlotIndex, F),
}

impl<F> Phase<F> {
    const fn slot(&self) -> indices::SlotIndex {
        match self {
            Self::Vacant(_, slot) | Self::Active(_, slot, _) => *slot,
        }
    }
}

pub struct State<'d, Tag: route::Tag, B: Copy + 'd = ()> {
    epoch: Epoch,
    driver: route::Brand<'d, Tag>,
    phase: Phase<flight::Flight<'d, Tag::Class, B>>,
}

impl<'d, Tag: route::Tag, B: Copy> State<'d, Tag, B> {
    pub fn new(target: route::Target<'d, Tag>) -> Self {
        Self {
            epoch: target.epoch(),
            driver: target.driver,
            phase: Phase::Vacant(Vacant::Ready, target.slot()),
        }
    }

    pub fn progress(&self) -> ControlFlow<(), bool> {
        match self.phase {
            Phase::Vacant(Vacant::Ready | Vacant::ProbeDeferred, _)
            | Phase::Active(Active::CancelDeferred, ..) => ControlFlow::Break(()),
            Phase::Vacant(Vacant::Idle, _) => ControlFlow::Continue(false),
            _ => ControlFlow::Continue(true),
        }
    }

    pub(in crate::driver::retained) fn prepare(&mut self) -> ControlFlow<()> {
        match &mut self.phase {
            Phase::Vacant(mode @ (Vacant::Ready | Vacant::Deferred), _) => {
                *mode = Vacant::Ready;
                ControlFlow::Continue(())
            }
            _ => ControlFlow::Break(()),
        }
    }

    pub(crate) fn operation(&self) -> route::Operation<'d, Tag> {
        route::Space {
            driver: self.driver,
        }
        .bind(self.phase.slot(), self.epoch)
        .dispatch()
    }

    pub(crate) fn apply(
        &mut self,
        flight: Result<flight::Flight<'d, Tag::Class, B>, result::SubmitError>,
    ) -> Submission {
        let probing = matches!(self.phase, Phase::Vacant(Vacant::ProbeDeferred, _));
        let slot = self.phase.slot();
        match flight {
            Ok(flight) => {
                let mode = if probing {
                    Active::Probing
                } else {
                    Active::Armed
                };
                self.phase = Phase::Active(mode, slot, flight);
                Submission::Armed
            }
            Err(error) => match error.cause() {
                result::SubmitCause::Full => {
                    let mode = if probing {
                        Vacant::ProbeDeferred
                    } else {
                        Vacant::Deferred
                    };
                    self.phase = Phase::Vacant(mode, slot);
                    Submission::Deferred
                }
                result::SubmitCause::IdentityExhausted | result::SubmitCause::Reactor(_) => {
                    self.phase = Phase::Vacant(Vacant::Idle, slot);
                    Submission::Failed(error)
                }
            },
        }
    }

    pub fn stop(&mut self, driver: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>) {
        match &mut self.phase {
            Phase::Vacant(mode, _) => *mode = Vacant::Idle,
            Phase::Active(Active::Cancelling, ..) => {}
            Phase::Active(mode, _, flight) => match flight.try_cancel(driver.context()) {
                Err(admit::Error::Full(_)) => *mode = Active::CancelDeferred,
                Ok(_) => *mode = Active::Cancelling,
                Err(admit::Error::Rejected(ref failure)) => {
                    *mode = Active::Cancelling;
                    driver.rejected(failure);
                }
            },
        }
    }

    pub fn is_live(&self) -> bool {
        matches!(
            self.phase,
            Phase::Active(..) | Phase::Vacant(Vacant::Waiting, _)
        )
    }

    pub fn finish(
        &mut self,
        proof: &mut finish::Finish<'_, 'd, impl Report<Event = crate::Reported>>,
    ) {
        let idle = Phase::Vacant(Vacant::Idle, self.phase.slot());
        if let Phase::Active(_, _, flight) = mem::replace(&mut self.phase, idle) {
            flight.finish(proof);
        }
    }
}

impl<'d, Tag: route::Tag> State<'d, Tag> {
    pub fn begin(&mut self) -> Option<Arming<'_, 'd, Tag>> {
        if self.prepare().is_break() {
            return None;
        }
        Some(Arming { state: self })
    }

    pub fn begin_retry(&mut self) -> Option<Arming<'_, 'd, Tag>> {
        match &mut self.phase {
            Phase::Vacant(mode @ (Vacant::Ready | Vacant::Deferred | Vacant::ProbeDeferred), _) => {
                *mode = Vacant::ProbeDeferred;
                Some(Arming { state: self })
            }
            _ => None,
        }
    }

    pub fn wait(&mut self) {
        if let Phase::Vacant(mode @ Vacant::Ready, _) = &mut self.phase {
            *mode = Vacant::Waiting;
        }
    }

    /// Restarts a stopped operation only after its native flight has retired.
    pub fn restart(&mut self) {
        if let Phase::Vacant(mode @ Vacant::Idle, _) = &mut self.phase {
            *mode = Vacant::Ready;
        }
    }

    pub fn resume(&mut self) -> Resume {
        if let Phase::Vacant(mode @ Vacant::Waiting, _) = &mut self.phase {
            *mode = Vacant::Ready;
            Resume::Resumed
        } else {
            Resume::Unchanged
        }
    }

    pub fn settle_probe(&mut self) {
        if let Phase::Active(mode @ Active::Probing, ..) = &mut self.phase {
            *mode = Active::Armed;
        }
    }

    pub fn complete(&mut self, token: route::Erased<'d, Tag::Class>, flow: Flow) -> Disposition {
        let Phase::Active(mode, slot, flight) = &self.phase else {
            return Disposition::Discard;
        };
        if !flight.matches(token) {
            return Disposition::Discard;
        }
        let (next, outcome) = mode.outcome();
        if flow == Flow::Last {
            if flight.is_pending() {
                return Disposition::Discard;
            }
            self.phase = Phase::Vacant(next, *slot);
        }
        outcome
    }
}

impl<'d, Tag: route::Tag<Class = kind::Accept>> State<'d, Tag, addr::Storage> {
    pub(super) fn take<'a>(
        &mut self,
        token: route::Erased<'d, kind::Accept>,
        slots: &'a mut flight::raw::Slots<'d, Tag, addr::Storage>,
    ) -> Option<(Disposition, &'a addr::Storage)> {
        let Phase::Active(mode, slot, flight) = &self.phase else {
            return None;
        };
        if !flight.matches(token) {
            return None;
        }
        let (next, outcome) = mode.outcome();
        let next = Phase::Vacant(next, *slot);
        let Phase::Active(mode, slot, flight) = mem::replace(&mut self.phase, next) else {
            unreachable!("phase")
        };
        match flight.take(slots) {
            Ok(peer) => Some((outcome, peer)),
            Err(flight) => {
                self.phase = Phase::Active(mode, slot, flight);
                None
            }
        }
    }
}

const _: () = {
    type Route = route::KeyTag<1, kind::Recv>;
    assert!(mem::size_of::<Phase<flight::Flight<'static>>>() == 16);
    assert!(mem::size_of::<State<'static, Route>>() == 24);
    assert!(mem::size_of::<Option<State<'static, Route>>>() == 24);
    assert!(mem::align_of::<State<'static, Route>>() == mem::align_of::<Epoch>());
    assert!(
        mem::size_of::<State<'static, Route>>()
            == mem::size_of::<(
                route::Operation<'static, Route>,
                Option<flight::Flight<'static>>,
            )>()
    );
};
