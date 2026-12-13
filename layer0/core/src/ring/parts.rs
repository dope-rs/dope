use std::num;

use dope_sys::{
    Errno, engine,
    io::reactor::{
        complete::flags::Flow,
        event::{Reclaimed, Report, fault},
    },
    ring::cqe::outcome::Returned,
    table::closed::File,
    table::token::{
        Codec, Tuning as _,
        frame::{self, Decode as _},
        host::Cancel,
    },
};

use crate::{
    Fault, Observed, Occupied, Token,
    driver::{
        receive,
        retained::flight::{self, Complete},
        route::Control,
    },
    io::{
        fd::{self, access::Access, domain::retire::Closed},
        transfer::Len,
    },
    ring::{Decoded, Subject, Table, Violation, tuning::Missing},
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

    pub(super) fn close_prep(
        &self,
        frame: Frame,
        report: &mut impl Report<Event = crate::Reported>,
    ) {
        if let Err(cause) = self.raw.outcome.aborted() {
            let fault = self.reject(
                fault::Subject::Control(frame.control()),
                fault::Violation::Outcome(cause),
            );
            report.report(Reclaimed::Fault(fault));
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

    pub(super) fn tuning_value(
        &self,
        state: &Occupied<'_>,
        control: Control,
    ) -> Result<Result<u32, Errno>, Fault> {
        let (expected, value) = state.output();
        let cause = match self.raw.outcome.bytes() {
            Ok(Ok(actual)) if actual.get() as usize == expected => return Ok(Ok(value)),
            Ok(Ok(actual)) => Returned::value(actual),
            Ok(Err(error)) => return Ok(Err(error)),
            Err(error) => error,
        };
        Err(self.reject(
            fault::Subject::Control(control),
            fault::Violation::Outcome(cause),
        ))
    }

    pub(super) fn advance<'a>(
        &mut self,
        table: &'a mut Table,
        tune: Tune,
        control: Control,
    ) -> Result<Option<Occupied<'a>>, Fault> {
        match table.complete(tune.slot().raw(), &mut self.raw.outcome) {
            Ok(state) => Ok(state),
            Err(missing) => {
                let cause = match missing {
                    Missing::Slot => fault::Violation::Slot,
                    Missing::Vacant => fault::Violation::Control,
                };
                Err(self.reject(fault::Subject::Control(control), cause))
            }
        }
    }

    pub(super) fn reject_raw(
        &self,
        fds: &Access<'_>,
        cause: fault::Raw<receive::Selection>,
    ) -> Fault {
        let closed = match self.raw.token.closed() {
            Some(returned) => fds.retirement().bind(returned),
            None => Closed::Missing,
        };
        let failure = match closed {
            Closed::Class {
                echo,
                expected,
                observed,
            } => {
                echo.retry();
                fault::Violation::RawClass {
                    cause,
                    expected,
                    observed,
                }
            }
            other => {
                if let Closed::Ready(echo) = other {
                    echo.retry();
                }
                fault::Violation::Raw(cause)
            }
        };
        self.reject(fault::Subject::Unbound, failure)
    }

    pub(super) fn returned(
        &self,
        returned: fd::Returned,
        fds: &Access<'_>,
        report: &mut impl Report<Event = crate::Reported>,
    ) -> Result<(), Fault> {
        let failure = match fds.retirement().bind(returned) {
            Closed::Ready(echo) => {
                if self.plain().is_ok() && self.raw.outcome.is_zero() {
                    echo.complete();
                    return Ok(());
                }
                if <crate::Backend as engine::raw::Native>::SYNC_CLOSE
                    && let Ok(Err(errno)) = self.unit()
                {
                    report.report(Reclaimed::Close {
                        slot: echo.complete(),
                        file: File::Closed(Err(errno)),
                        reactor: Ok(()),
                    });
                    return Ok(());
                }
                echo.retry();
                fault::Violation::Close
            }
            Closed::Class {
                echo,
                expected,
                observed,
            } => {
                echo.retry();
                fault::Violation::Class { expected, observed }
            }
            Closed::Missing => return Err(self.unbound()),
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
