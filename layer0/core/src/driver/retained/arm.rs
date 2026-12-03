use dope_sys::io::reactor::{
    complete::flags::Flow,
    event::{Report, kind},
};
use o3::base::num::Epoch;
use std::{
    mem::{self, MaybeUninit},
    ops::ControlFlow,
};

use crate::{
    driver::{
        self,
        life::{self, finish},
        result,
        retained::{self, flight, flight::cancel},
        route::{self, indices},
    },
    io::fd::handles,
};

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
    state: &'a mut State<'d, Tag>,
}

impl<'d, Tag: route::Tag> Arming<'_, 'd, Tag> {
    pub fn accept(
        self,
        driver: &mut driver::Local<'d>,
        slots: &flight::raw::Slots<'d, Tag>,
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
    assert!(mem::size_of::<Submission>() == 1);
};

#[derive(Clone, Copy, Eq, PartialEq)]
enum Phase {
    Ready,
    Armed,
    Deferred,
    CancelDeferred,
    Cancelling,
    Idle,
    Waiting,
    Probing,
    ProbeDeferred,
}

pub struct State<'d, Tag: route::Tag> {
    epoch: Epoch,
    slot: indices::SlotIndex,
    driver: route::Brand<'d, Tag>,
    phase: Phase,
    flight: MaybeUninit<flight::Flight<'d, Tag::Class>>,
}

impl<'d, Tag: route::Tag> State<'d, Tag> {
    pub fn new(target: route::Target<'d, Tag>) -> Self {
        Self {
            epoch: target.epoch(),
            slot: target.slot(),
            driver: target.driver,
            phase: Phase::Ready,
            flight: MaybeUninit::uninit(),
        }
    }

    pub fn progress(&self) -> ControlFlow<(), bool> {
        match self.phase {
            Phase::Ready | Phase::ProbeDeferred | Phase::CancelDeferred => ControlFlow::Break(()),
            Phase::Deferred
            | Phase::Armed
            | Phase::Probing
            | Phase::Cancelling
            | Phase::Waiting => ControlFlow::Continue(true),
            Phase::Idle => ControlFlow::Continue(false),
        }
    }

    /// Each caller retains an exclusive arming loan, so its abandoned outcome
    /// can be installed before native submission without a transient phase.
    pub(in crate::driver::retained) fn prepare(&mut self) -> ControlFlow<()> {
        if !matches!(self.phase, Phase::Ready | Phase::Deferred) {
            return ControlFlow::Break(());
        }
        self.phase = Phase::Ready;
        ControlFlow::Continue(())
    }

    pub(in crate::driver::retained) fn operation(&self) -> route::Operation<'d, Tag> {
        route::Space {
            driver: self.driver,
        }
        .bind(self.slot, self.epoch)
        .dispatch()
    }

    pub(in crate::driver::retained) fn apply(
        &mut self,
        flight: Result<flight::Flight<'d, Tag::Class>, result::SubmitError>,
    ) -> Submission {
        let probing = self.phase == Phase::ProbeDeferred;
        match flight {
            Ok(flight) => {
                self.flight.write(flight);
                self.phase = if probing {
                    Phase::Probing
                } else {
                    Phase::Armed
                };
                Submission::Armed
            }
            Err(error) => match error.cause() {
                result::SubmitCause::Full => {
                    self.phase = if probing {
                        Phase::ProbeDeferred
                    } else {
                        Phase::Deferred
                    };
                    Submission::Deferred
                }
                result::SubmitCause::IdentityExhausted => {
                    self.phase = Phase::Idle;
                    Submission::Failed(error)
                }
            },
        }
    }

    pub fn stop(&mut self, driver: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>) {
        match self.phase {
            Phase::Ready | Phase::Deferred | Phase::Waiting | Phase::ProbeDeferred => {
                self.phase = Phase::Idle
            }
            Phase::Armed | Phase::Probing | Phase::CancelDeferred => {
                // SAFETY: these private phases retain one initialized flight.
                let flight = unsafe { self.flight.assume_init_mut() };
                match flight.try_stop(driver.context()) {
                    Ok(
                        cancel::Outcome::Submitted
                        | cancel::Outcome::Queued
                        | cancel::Outcome::Completed,
                    ) => self.phase = Phase::Cancelling,
                    Ok(cancel::Outcome::Deferred) => self.phase = Phase::CancelDeferred,
                    Err(ref failure) => {
                        self.phase = Phase::Cancelling;
                        driver.rejected(failure);
                    }
                }
            }
            Phase::Cancelling | Phase::Idle => {}
        }
    }

    pub fn is_live(&self) -> bool {
        !matches!(
            self.phase,
            Phase::Ready | Phase::Deferred | Phase::ProbeDeferred | Phase::Idle
        )
    }

    pub fn finish(
        &mut self,
        proof: &mut finish::Finish<'_, 'd, impl Report<Event = crate::Reported>>,
    ) {
        if matches!(
            self.phase,
            Phase::Armed | Phase::Probing | Phase::CancelDeferred | Phase::Cancelling
        ) {
            // SAFETY: this active phase owns the flight; finish consumes it once.
            let flight = unsafe { self.flight.assume_init_read() };
            flight.finish(proof);
        }
        self.phase = Phase::Idle;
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
        if !matches!(
            self.phase,
            Phase::Ready | Phase::Deferred | Phase::ProbeDeferred
        ) {
            return None;
        }
        self.phase = Phase::ProbeDeferred;
        Some(Arming { state: self })
    }

    pub fn wait(&mut self) {
        if self.phase == Phase::Ready {
            self.phase = Phase::Waiting;
        }
    }

    pub fn resume(&mut self) {
        if self.phase == Phase::Waiting {
            self.phase = Phase::Ready;
        }
    }

    /// Restarts a stopped operation only after its native flight has retired.
    pub fn restart(&mut self) {
        if self.phase == Phase::Idle {
            self.phase = Phase::Ready;
        }
    }

    pub fn try_resume(&mut self) -> Resume {
        if self.phase != Phase::Waiting {
            return Resume::Unchanged;
        }
        self.phase = Phase::Ready;
        Resume::Resumed
    }

    pub fn settle_probe(&mut self) {
        if self.phase == Phase::Probing {
            self.phase = Phase::Armed;
        }
    }

    pub fn complete(&mut self, token: route::Erased<'d, Tag::Class>, flow: Flow) -> Disposition {
        let (phase, result) = match self.phase {
            Phase::Armed => (Phase::Ready, Disposition::Deliver),
            Phase::Probing => (Phase::Ready, Disposition::Probe),
            Phase::CancelDeferred | Phase::Cancelling => (Phase::Idle, Disposition::Retiring),
            Phase::Ready
            | Phase::Deferred
            | Phase::Idle
            | Phase::Waiting
            | Phase::ProbeDeferred => return Disposition::Discard,
        };
        // SAFETY: the match admitted only the four phases owning a flight.
        let flight = unsafe { self.flight.assume_init_ref() };
        if !flight.matches(token) {
            return Disposition::Discard;
        }
        if flow == Flow::Last {
            if flight.is_pending() {
                return Disposition::Discard;
            }
            // SAFETY: the matching terminal flight is no longer pending.
            // Its sole Drop completes before the original next-phase write.
            unsafe { self.flight.assume_init_drop() };
            self.phase = phase;
        }
        result
    }
}

impl<Tag: route::Tag> Drop for State<'_, Tag> {
    fn drop(&mut self) {
        if matches!(
            self.phase,
            Phase::Armed | Phase::Probing | Phase::CancelDeferred | Phase::Cancelling
        ) {
            // SAFETY: exactly these private phases retain an initialized flight.
            unsafe { self.flight.assume_init_drop() };
        }
    }
}

const _: () = {
    type Route = route::KeyTag<1, kind::Recv>;
    assert!(mem::size_of::<Phase>() == 1);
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
