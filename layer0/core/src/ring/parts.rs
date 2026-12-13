use std::num;

use dope_sys::{
    Errno, engine,
    io::reactor::{
        complete::flags::Flow,
        event::{Reclaimed, Report, fault},
    },
    ring::cqe::outcome::{Outcome, Returned},
    table::closed::File,
    table::token::{
        Codec, Tuning as _,
        frame::{self, Decode as _},
        host::Cancel,
    },
};

use crate::{
    Fault, Observed, Token,
    driver::{
        receive,
        retained::flight::{self, Complete},
    },
    io::{
        fd::{
            self,
            access::Access,
            domain::retire::{Decision, Rejected},
        },
        transfer::Len,
    },
    ring::{Decoded, Subject, Table, Violation},
};

type Tune = <Token as Codec>::Tuning;
type Frame = <Token as Codec>::Frame;

pub(super) struct Parts {
    pub(super) raw: Observed,
}

impl Parts {
    pub(super) fn reject(&self, subject: Subject, cause: Violation) -> Fault {
        fault::Fault {
            observation: (&self.raw).into(),
            subject,
            violation: cause,
        }
    }

    pub(super) fn flow(&self) -> Flow {
        self.raw.flags.meta().flow()
    }

    pub(super) fn unbound(&self) -> Fault {
        self.reject(fault::Subject::Unbound, fault::Violation::UserData)
    }

    pub(super) fn frame(&self, control: Frame) -> frame::Control<Tune> {
        if self.plain().is_ok() {
            control.decode()
        } else {
            frame::Control::Unknown
        }
    }

    pub(super) fn control(&self, frame: Frame) -> Fault {
        self.reject(
            fault::Subject::Control(frame.control()),
            fault::Violation::Control,
        )
    }

    pub(super) fn close_prep(&self, frame: Frame) -> Result<(), Fault> {
        match self.raw.outcome.aborted() {
            Ok(()) => Ok(()),
            Err(cause) => Err(self.reject(
                fault::Subject::Control(frame.control()),
                fault::Violation::Outcome(cause),
            )),
        }
    }

    pub(super) fn bytes(&self) -> Decoded<Len> {
        self.plain()?;
        Ok(self
            .raw
            .outcome
            .bytes()
            .map_err(fault::Violation::Outcome)?
            .map(Len::from))
    }

    pub(super) fn poll(&self) -> Decoded<num::NonZero<u32>> {
        self.plain()?;
        let outcome = self
            .raw
            .outcome
            .bytes()
            .map_err(fault::Violation::Outcome)?;
        match outcome {
            Ok(value) => num::NonZero::new(value.get())
                .map(Ok)
                .ok_or_else(|| fault::Violation::Outcome(Returned::value(value))),
            Err(error) => Ok(Err(error)),
        }
    }

    pub(super) fn unit(&self) -> Decoded<()> {
        self.plain()?;
        self.raw.outcome.unit().map_err(fault::Violation::Outcome)
    }

    pub(super) fn plain(&self) -> Result<(), Violation> {
        if self.raw.flags.0 != 0 {
            return Err(fault::Violation::Result);
        }
        Ok(())
    }

    pub(super) fn reject_raw(
        &self,
        fds: &Access<'_>,
        cause: fault::Raw<receive::Selection>,
    ) -> Fault {
        let failure = if let Some(returned) = self.raw.token.closed()
            && let Err(Rejected::Class { expected, observed }) =
                fds.retirement().resolve(returned, Decision::Quarantine)
        {
            fault::Violation::RawClass {
                cause,
                expected,
                observed,
            }
        } else {
            fault::Violation::Raw(cause)
        };
        self.reject(fault::Subject::Unbound, failure)
    }

    pub(super) fn returned(
        &self,
        returned: fd::Returned,
        fds: &Access<'_>,
        report: &mut impl Report<Event = crate::Reported>,
    ) -> Result<(), Fault> {
        const SYNC: bool = <crate::Backend as engine::raw::Native>::SYNC_CLOSE;
        let outcome = self.raw.outcome;
        let mut error = None;
        let decision = if self.plain().is_err() {
            Decision::Quarantine
        } else if outcome.is_zero() {
            Decision::Complete
        } else if SYNC && let Ok(Err(errno)) = outcome.unit() {
            error = Some(errno);
            Decision::Complete
        } else if !SYNC && outcome == Outcome::from_error(Errno::CANCELED) {
            Decision::Retry
        } else {
            Decision::Quarantine
        };
        let failure = match fds.retirement().resolve(returned, decision) {
            Ok(slot) => {
                if let Some(errno) = error {
                    report.report(Reclaimed::Close {
                        slot,
                        file: File::Closed(Err(errno)),
                        reactor: Ok(()),
                    });
                }
                return Ok(());
            }
            Err(Rejected::Outcome) => fault::Violation::Close,
            Err(Rejected::Class { expected, observed }) => {
                fault::Violation::Class { expected, observed }
            }
            Err(Rejected::Missing) => return Err(self.unbound()),
        };
        Err(self.reject(fault::Subject::Unbound, failure))
    }

    pub(super) fn cancel(
        &self,
        state: &mut Table,
        cancel: Cancel<flight::Echo, Tune>,
    ) -> Result<(), Fault> {
        let subject = match &cancel {
            Cancel::Flight(echo) => fault::Subject::CancelFlight(fault::Echo::new(*echo)),
            Cancel::Tuning(tune) => fault::Subject::CancelTuning(tune.slot()),
        };
        if self.plain().is_err() {
            return Err(self.reject(subject, fault::Violation::Control));
        }
        let outcome = self.raw.outcome;
        if outcome.is_error()
            && let Cancel::Tuning(tune) = &cancel
        {
            state.retry_cancel(tune.slot().raw());
        }
        match outcome.canceled() {
            Ok(()) => Ok(()),
            Err(cause) => Err(self.reject(subject, fault::Violation::Outcome(cause))),
        }
    }

    pub(super) fn reject_bound(&self, flight: Complete<'_>, cause: Violation) -> Fault {
        let target = flight.reject(self.flow());
        self.reject(fault::Subject::Target(target), cause)
    }
}
