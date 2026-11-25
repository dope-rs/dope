use domain::retire;
use dope_sys::{
    engine::ring::Backend as _,
    io::{
        reactor::complete::{
            Outcome as _, Packet as _, Record as _, packet,
            packet::record::{Map as _, Selection},
            resolve::Reclaimed,
        },
        socket::option::tuning,
    },
    probe::Stopped,
    table::{
        token,
        token::{Codec as _, frame, frame::Decode as _, host, host::Drain as _},
    },
};
use o3::mem::slot;
use poll::{
    fault,
    fault::{Raw, Violation},
};

use crate::{
    Errno,
    driver::{life::Local, receive::tokens, result::poll, retained::flight, route, route::indices},
    io::{
        self, Event,
        event::batch::Flow,
        fd::{domain, handles},
        outputs, transfer,
    },
    ring::cqe::{
        Binding, CloseToken, Decoded, Frame, Observation, Packet, Record, Returned, Selected,
        Token, Tune, Tuned, Tuning,
    },
};

#[repr(transparent)]
pub(crate) struct Envelope<'d>(pub(super) Packet<'d>);

#[repr(transparent)]
pub(crate) struct Rejected<'d>(Stopped<Option<tokens::Token<'d, Selected>>, fault::Fault>);

impl<'d> From<Rejected<'d>> for Stopped<Option<tokens::Token<'d, Selected>>, fault::Fault> {
    fn from(rejected: Rejected<'d>) -> Self {
        rejected.0
    }
}

impl<'d> Envelope<'d> {
    pub(super) fn reject(self, subject: fault::Subject, cause: Violation) -> Rejected<'d> {
        let (parts, buffer) = self.0.into_parts();
        let observed = Observation::new(parts.token, parts.outcome, parts.flags);
        Rejected(Stopped {
            state: buffer,
            cause: fault::Fault {
                observation: fault::Observation::new(observed),
                subject,
                violation: cause,
            },
        })
    }

    fn reject_close(self, echo: retire::Echo<'_>, cause: Violation) -> Rejected<'d> {
        let _ = self.0.try_retire(echo);
        self.reject(fault::Subject::Unbound, cause)
    }

    fn reject_both(
        self,
        echo: retire::Echo<'_>,
        cause: Raw,
        expected: handles::Retirement,
        observed: handles::Retirement,
    ) -> Rejected<'d> {
        use host::Echo as _;
        echo.retry();
        self.reject(
            fault::Subject::Unbound,
            Violation::RawClass {
                cause,
                expected,
                observed,
            },
        )
    }

    fn reject_raw(self, local: &Local<'d>, cause: Raw) -> Rejected<'d> {
        let retire = local.driver.descriptors().retirement();
        match self
            .0
            .parts()
            .token
            .closed()
            .map_or(host::Closed::Missing, |returned| retire.bind(returned))
        {
            host::Closed::Ready(echo) => self.reject_close(echo, Violation::Raw(cause)),
            host::Closed::Class {
                echo,
                expected,
                observed,
            } => self.reject_both(echo, cause, expected, observed),
            host::Closed::Missing => self.reject(fault::Subject::Unbound, Violation::Raw(cause)),
        }
    }
}

impl<'d> From<Stopped<(Envelope<'d>, fault::Subject), Returned>> for Rejected<'d> {
    fn from(stopped: Stopped<(Envelope<'d>, fault::Subject), Returned>) -> Self {
        let Stopped {
            state: (packet, subject),
            cause,
        } = stopped;
        packet.reject(subject, Violation::Outcome(cause))
    }
}

impl<'d> Envelope<'d> {
    pub(super) fn flow(&self) -> Flow {
        self.0.flow()
    }

    pub(super) fn bytes(&self) -> Result<Result<transfer::Len, Errno>, Returned> {
        Ok(self
            .0
            .parts()
            .outcome
            .bytes()?
            .map(transfer::Len::from_bound))
    }

    pub(super) fn unit(&self) -> Result<Result<(), Errno>, Returned> {
        self.0.parts().outcome.unit()
    }

    #[inline(always)]
    fn admit(local: &Local<'d>, entry: Decoded<'d>) -> Result<Self, Rejected<'d>> {
        const {
            assert!(std::mem::size_of::<Self>() == 3 * std::mem::size_of::<usize>());
            assert!(std::mem::align_of::<Self>() == std::mem::align_of::<usize>());
            assert!(std::mem::size_of::<Rejected<'d>>() == 8 * std::mem::size_of::<usize>());
            assert!(std::mem::align_of::<Rejected<'d>>() == std::mem::align_of::<usize>());
            assert!(std::mem::size_of::<Token>() == std::mem::size_of::<u64>());
            assert!(std::mem::size_of::<Tune>() == std::mem::size_of::<indices::SlotIndex>());
            assert!(std::mem::size_of::<Frame>() == std::mem::size_of::<route::Control>());
            assert!(std::mem::size_of::<CloseToken<'static>>() == std::mem::size_of::<u64>());
        }
        let (parts, buffer) = Record::into_parts(entry);
        let buffer = match buffer {
            Selection::None => Ok(None),
            Selection::Selected(buffer) => Ok(Some(buffer)),
            Selection::Invalid(fault) => Err(fault),
        };
        match Packet::try_new(parts, buffer) {
            Ok(packet) => Ok(Self(packet)),
            Err(Stopped {
                state: packet,
                cause,
            }) => {
                let cause = match cause {
                    packet::Invalid::Buffer(fault) => Raw::BufferIndex(fault.into_public()),
                    packet::Invalid::Flags => Raw::Flags,
                };
                Err(Self(packet).reject_raw(local, cause))
            }
        }
    }

    fn returned(self, returned: retire::Returned, local: &Local<'d>) -> Result<(), Rejected<'d>> {
        use host::Echo as _;
        let drain = flight::Drain::new(local.flights, local.driver);
        match drain.retired(returned) {
            host::Closed::Ready(echo) => self.close(echo),
            host::Closed::Class {
                echo,
                expected,
                observed,
            } => {
                echo.retry();
                Err(self.class_fault(expected, observed))
            }
            host::Closed::Missing => Err(self.unbound()),
        }
    }

    fn unbound(self) -> Rejected<'d> {
        self.reject(fault::Subject::Unbound, Violation::UserData)
    }

    fn frame(&self, control: Frame) -> frame::Control<Tune> {
        if self.0.is_plain() {
            control.decode()
        } else {
            frame::Control::Unknown
        }
    }

    fn bind<'q>(
        self,
        key: flight::raw::Echo,
        local: &'q Local<'d>,
    ) -> Result<Binding<'q, 'd>, Rejected<'d>> {
        let drain = flight::Drain::new(local.flights, local.driver);
        match drain.bind(key) {
            Some(bound) => Ok(Binding::new(self, bound)),
            None => Err(self.unbound()),
        }
    }

    fn control(self, frame: Frame) -> Rejected<'d> {
        self.reject(fault::Subject::Control(frame.control()), Violation::Control)
    }

    fn cancel(
        self,
        state: &mut Tuning,
        cancel: host::Cancel<flight::raw::Echo, Tune>,
    ) -> Result<(), Rejected<'d>> {
        use token::Tuning as _;
        let subject = match &cancel {
            host::Cancel::Flight(echo) => fault::Subject::CancelFlight(fault::Echo::new(*echo)),
            host::Cancel::Tuning(tune) => fault::Subject::CancelTuning(tune.slot()),
        };
        if !self.0.is_plain() {
            return Err(self.reject(subject, Violation::Control));
        }
        let outcome = self.0.parts().outcome;
        if outcome.is_error()
            && let host::Cancel::Tuning(tune) = &cancel
        {
            tuning::Table::retry_cancel(state, tune.slot().raw());
        }
        outcome.canceled().map_err(|cause| Stopped {
            state: (self, subject),
            cause,
        })?;
        Ok(())
    }

    fn close(self, echo: retire::Echo<'d>) -> Result<(), Rejected<'d>> {
        if self.0.try_retire(echo).is_ok() {
            Ok(())
        } else {
            Err(self.reject(fault::Subject::Unbound, Violation::Close))
        }
    }

    fn class_fault(
        self,
        expected: handles::Retirement,
        observed: handles::Retirement,
    ) -> Rejected<'d> {
        self.reject(
            fault::Subject::Unbound,
            Violation::Class { expected, observed },
        )
    }
}

impl<'d> Envelope<'d> {
    pub(in crate::ring) fn resolve<'event>(
        local: &mut Local<'d>,
        entry: Decoded<'d>,
        output: slot::Vacant<'event, Event<'d>>,
    ) -> Result<Option<slot::Occupied<'event, Event<'d>>>, Rejected<'d>> {
        let packet = Self::admit(local, entry)?;
        let internal = match packet.0.parts().token.decode() {
            token::Decoded::Flight(key) => {
                return packet.bind(key, local)?.resolve(output).map(Some);
            }
            token::Decoded::Framework(control) => {
                let output = match packet.frame(control) {
                    frame::Control::Shutdown => {
                        packet
                            .0
                            .parts()
                            .outcome
                            .shutdown()
                            .map_err(|cause| Stopped {
                                state: (packet, fault::Subject::Control(control.control())),
                                cause,
                            })?;
                        local.lifecycle.source = None;
                        output.insert(outputs::shutdown())
                    }
                    frame::Control::Tuning(tune) => {
                        let (tuned, outcome) = Tuned::bind(local, tune, packet, control.control())?;
                        tuned.complete(outcome, output)
                    }
                    frame::Control::ClosePrep | frame::Control::Unknown => {
                        return Err(packet.control(control));
                    }
                };
                return Ok(Some(output));
            }
            token::Decoded::Close(returned) => packet.returned(returned, local),
            token::Decoded::CancelFlight(key) => {
                packet.cancel(local.backend.tuning(), host::Cancel::Flight(key))
            }
            token::Decoded::CancelTuning(tune) => {
                packet.cancel(local.backend.tuning(), host::Cancel::Tuning(tune))
            }
            token::Decoded::Invalid => Err(packet.unbound()),
        };
        internal.map(|()| None)
    }

    pub(in crate::ring) fn reclaim(
        local: &mut Local<'d>,
        entry: Decoded<'d>,
    ) -> Result<(), Rejected<'d>> {
        let packet = Self::admit(local, entry)?;
        let control = match packet.0.parts().token.decode() {
            token::Decoded::Flight(key) => {
                let Reclaimed {
                    buffer,
                    report,
                    result,
                } = packet.bind(key, local)?.reclaim()?;
                if let Some(buffer) = buffer {
                    buffer.release(local);
                }
                if let Some(report) = report {
                    local.lifecycle.report(report);
                }
                return result;
            }
            token::Decoded::Framework(control) => control,
            token::Decoded::Close(returned) => return packet.returned(returned, local),
            token::Decoded::CancelFlight(key) => {
                return packet.cancel(local.backend.tuning(), host::Cancel::Flight(key));
            }
            token::Decoded::CancelTuning(tune) => {
                return packet.cancel(local.backend.tuning(), host::Cancel::Tuning(tune));
            }
            token::Decoded::Invalid => return Err(packet.unbound()),
        };
        let report = match packet.frame(control) {
            frame::Control::Tuning(tune) => {
                let (tuned, outcome) = Tuned::bind(local, tune, packet, control.control())?;
                tuned.reclaim(outcome)
            }
            frame::Control::Shutdown => {
                let outcome = packet.0.parts().outcome;
                outcome.stopped().map_err(|cause| Stopped {
                    state: (packet, fault::Subject::Control(control.control())),
                    cause,
                })?;
                if local.lifecycle.source.is_some() && outcome.is_error() {
                    return Ok(());
                }
                io::Reclaimed::Shutdown
            }
            frame::Control::ClosePrep => {
                packet
                    .0
                    .parts()
                    .outcome
                    .aborted()
                    .map_err(|cause| Stopped {
                        state: (packet, fault::Subject::Control(control.control())),
                        cause,
                    })?;
                return Ok(());
            }
            frame::Control::Unknown => return Err(packet.control(control)),
        };
        local.lifecycle.report(report);
        Ok(())
    }
}
