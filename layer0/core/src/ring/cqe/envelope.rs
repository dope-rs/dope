use std::task::Poll;

use dope_sys::{
    Errno,
    engine::ring::Backend as _,
    io::{
        fd::Fd,
        file,
        reactor::complete::{self, Decode, Entry as _, Flags as _, Outcome as _, flags::Meta as _},
        socket::{self, option::tuning::{Missing, Occupied as _, Table}},
    },
    kernel::Returned as _,
    ring::ready::{Complete as _, Ready as _},
    table::token::{Codec as _, Tuning as _, frame::{self, Decode as _}, host::{self, Drain as _, Flight as _}},
};
use dope_uring::Progress as _;
use o3::mem::slot;

use crate::{
    Backend,
    driver::{
        Local,
        life::Lifecycle,
        receive::{self, tokens},
        result::poll::fault::{self, Raw, Violation},
        retained::flight,
        route::{self, indices::SlotIndex, kind, kind::Shape},
    },
    io::{
        self, Event,
        event::{self, Kind, batch::Flow, net::{accept, connect, recv::Completion, tuning}},
        fd::{domain::{self, retire}, handles},
        outputs,
        socket::Create,
        transfer,
    },
    ring::cqe::{Entry, NativeEntry, Occupied, Returned, Scalar, Selected, Token, Tune, Tuning},
};
use dope_sys::table::token;

pub(crate) struct Envelope<'d> {
    pub(crate) parts: Entry,
    pub(crate) buffer: Option<tokens::Token<'d, Selected<'d>>>,
}

impl<'d> Envelope<'d> {
    pub(crate) fn next<'event>(
        output: slot::raw::Vacant<'event, Self>,
        local: &mut Local<'d>,
    ) -> Option<Option<slot::Occupied<'event, Self>>> {
        let (ring, tuning) = local.backend.split();
        let parts = match tuning.next(ring.submission()) {
            Some(Some(tune)) => Entry {
                token: Token::tuning(tune),
                outcome: Scalar::from_error(dope_sys::Errno::CANCELED),
                flags: {
                    use dope_sys::io::reactor::complete::Entry;
                    <NativeEntry as Entry>::Flags::new(0)
                },
            },
            Some(None) => return Some(None),
            None => {
                let complete::Parts { token, outcome, flags } = ring.pop()?.into_parts();
                Entry { token, outcome, flags }
            },
        };
        Some(Some(output.insert(Self {
            parts,
            buffer: None,
        })))
    }

    pub(crate) fn admit(&mut self, local: &Local<'d>) -> Result<(), fault::Fault> {
        if let Some(bid) = self.parts.flags.meta().buffer() {
            // SAFETY: this original CQ issues one fresh BID from this Local's mapping.
            self.buffer = Some(
                match unsafe { tokens::Token::select(local.driver, bid.0) } {
                    Ok(buffer) => buffer,
                    Err(error) => {
                        return Err(self.reject_raw(
                            local,
                            Raw::BufferIndex(receive::Selection::from_native(error)),
                        ));
                    }
                },
            );
        }
        if !self.parts.flags.is_valid() {
            return Err(self.reject_raw(local, Raw::Flags));
        }
        Ok(())
    }

    pub(in crate::ring) fn reclaim(
        &mut self,
        life: &mut Lifecycle<'d, impl io::Report>,
    ) -> Result<(), fault::Fault> {
        let flight = match self.parts.token.decode() {
            token::Decoded::Flight(key) => {
                let drain = flight::Drain::new(life.local.flights, life.local.driver);
                let Some(flight) = drain.bind(key) else {
                    return Err(self.parts.unbound());
                };
                flight
            }
            token::Decoded::Framework(control) => {
                match self.parts.frame(control) {
                    frame::Control::Tuning(tune) => {

                        let control = control.control();
                        let state = match life
                            .local
                            .backend
                            .tuning()
                            .complete(tune.slot().raw(), &mut self.parts.outcome)
                        {
                            Ok(Some(state)) => state,
                            Ok(None) => return Ok(()),
                            Err(missing) => {
                                let cause = match missing {
                                    Missing::Slot => fault::Violation::Slot,
                                    Missing::Vacant => fault::Violation::Control,
                                };
                                return Err(self.parts.reject(fault::Subject::Control(control), cause));
                            }
                        };
                        let drain = flight::Drain::new(life.local.flights, life.local.driver);
                        let result = self.parts.tuning_value(&state, control)?;
                        let target = state.target();
                        let Some(flight) = drain.bind(target) else {
                            state.clear();
                            let echo = fault::Echo::new(target);
                            return Err(self.parts.reject(
                                fault::Subject::Tuning { echo, control },
                                fault::Violation::Stale(echo),
                            ));
                        };
                        let observed = flight.kind();
                        let event = match observed.into() {
                            Shape::Connect(proof) => {
                                let failed = state.option_failed();
                                state.clear();
                                io::Reclaimed::Connect {
                                    echo: fault::Echo::new(flight.bind(proof).end(Flow::Last)),
                                    result: result
                                        .map(|_| ())
                                        .map_err(|errno| super::classify(errno, failed)),
                                }
                            }
                            Shape::Tuning(proof) => {
                                state.clear();
                                io::Reclaimed::Tuning {
                                    echo: fault::Echo::new(flight.bind(proof).end(Flow::Last)),
                                    result: result.map(|_| ()),
                                }
                            }
                            _ => {
                                state.clear();
                                let echo = fault::Echo::new(flight.end(Flow::Last));
                                return Err(self.parts.reject(
                                    fault::Subject::Tuning { echo, control },
                                    fault::Violation::Tuning(observed),
                                ));
                            }
                        };
                        life.report.report(event);
                        return Ok(());
                    }
                    frame::Control::Shutdown => {
                        let outcome = self.parts.outcome;
                        if let Err(cause) = outcome.stopped() {
                            return Err(self.parts.reject(
                                fault::Subject::Control(control.control()),
                                Violation::Outcome(cause),
                            ));
                        }
                        if life.source.is_some() && outcome.is_error() {
                            return Ok(());
                        }
                        life.shutdown();
                    }
                    frame::Control::ClosePrep => {
                        return match self.parts.outcome.aborted() {
                            Ok(()) => Ok(()),
                            Err(cause) => Err(self.parts.reject(
                                fault::Subject::Control(control.control()),
                                Violation::Outcome(cause),
                            )),
                        };
                    }
                    frame::Control::Unknown => return Err(self.parts.control(control)),
                }
                return Ok(());
            }
            token::Decoded::Close(returned) => return self.returned(returned, &life.local),
            token::Decoded::CancelFlight(key) => {
                return self.cancel(life.local.backend.tuning(), host::Cancel::Flight(key));
            }
            token::Decoded::CancelTuning(tune) => {
                return self.cancel(life.local.backend.tuning(), host::Cancel::Tuning(tune));
            }
            token::Decoded::Invalid => return Err(self.parts.unbound()),
        };
        let report = match flight.kind().into() {
            Shape::Socket(proof) => {
                let outcome = match self.parts.unit() {
                    Ok(outcome) => outcome,
                    Err(cause) => return Err(self.reject_bound(flight, cause)),
                };
                let creation = match Self::creation(&flight, proof) {
                    Ok(creation) => creation,
                    Err(cause) => return Err(self.reject_bound(flight, cause)),
                };
                let driver = flight.driver();
                let echo = fault::Echo::new(flight.bind(proof).end(Flow::Last));
                let slot = *creation.as_ref();
                let result = match outcome {
                    Ok(()) => {
                        match driver.descriptors().complete(creation) {
                            domain::Create::Deliver => driver.descriptors().discard(slot),
                            domain::Create::Retired => {}
                        }
                        Ok(())
                    }
                    Err(errno) => {
                        driver.descriptors().fail_create(creation);
                        Err(socket::Create::socket(errno))
                    }
                };
                life.report.report(io::Reclaimed::Socket {
                    echo,
                    slot: slot.physical(),
                    result: result.map_err(Create::from_native),
                    close: None,
                });
                return Ok(());
            },
            Shape::Open(proof) => {
                if let Err(cause) = self.parts.plain() {
                    return Err(self.reject_bound(flight, cause));
                }
                // SAFETY: this selected original flight owns this native open result;
                // the same branch consumes both the result and its flight exactly once.
                let opened = match unsafe { <Backend as file::raw::Completion>::open(self.parts.outcome) } {
                    Ok(opened) => opened,
                    Err(cause) => return Err(self.reject_bound(flight, Violation::Outcome(Returned::invalid(cause)))),
                };
                let subject = fault::Subject::Target(flight.target(proof).into_token());
                let echo = fault::Echo::new(flight.bind(proof).end(Flow::Last));
                let (outcome, close) = match opened {
                    Ok(file) => (Ok(()), Some(<Backend as Fd>::close::<Errno>(file))),
                    Err(errno) => (Err(errno), None),
                };
                let report = io::Reclaimed::Open {
                    echo,
                    result: outcome,
                    close,
                };
                if let Some(Err(errno)) = close {
                    let cause = self.parts.reject(subject, Violation::Cleanup(errno));
                    life.report.report(report);
                    return Err(cause);
                }
                life.report.report(report);
                return Ok(());
            },
            Shape::Accept(proof) => {
                let outcome = match self.accepting(&flight) {
                    Ok(outcome) => outcome,
                    Err(cause) => return Err(self.reject_bound(flight, cause)),
                };
                let flow = self.parts.flow();
                let driver = flight.driver();
                let echo = fault::Echo::new(flight.bind(proof).end(flow));
                let result = outcome
                    .map(|accepted| driver.descriptors().abandon(accepted))
                    .map_err(accept::Failure::from);
                life
                    .report
                    .report(io::Reclaimed::Accept { echo, result, flow });
                return Ok(());
            },
            Shape::Recv(proof) => {
                let empty = self.buffer.is_none();
                let outcome = match self.parts.outcome.decode() {
                    Decode::Value(value) => {
                        if (value.get() == 0) != empty {
                            return Err(self.reject_bound(flight, Violation::Buffer));
                        }
                        Ok(value)
                    }
                    Decode::Error(errno) => {
                        if !empty {
                            return Err(self.reject_bound(flight, Violation::Buffer));
                        }
                        Err(errno)
                    }
                    Decode::Invalid(invalid) => {
                        return Err(self.reject_bound(flight, Violation::Outcome(Returned::invalid(invalid))));
                    }
                };
                let flow = self.parts.flow();
                let echo = fault::Echo::new(flight.bind(proof).end(flow));
                let result = outcome.map(|value| value.get() as usize);
                if let Some(buffer) = self.buffer.take() {
                    buffer.release(&mut life.local);
                }
                life
                    .report
                    .report(io::Reclaimed::Recv { echo, result, flow });
                return Ok(());
            },
            Shape::Send(_) | Shape::SendOwned(_) => {
                let result = match self.parts.bytes() {
                    Ok(result) => result,
                    Err(cause) => return Err(self.reject_bound(flight, cause)),
                };
                io::Reclaimed::Send {
                    echo: fault::Echo::new(flight.end(Flow::Last)),
                    result,
                }
            }
            Shape::Write(proof) => {
                let result = match self.parts.bytes() {
                    Ok(result) => result,
                    Err(cause) => return Err(self.reject_bound(flight, cause)),
                };
                io::Reclaimed::Write {
                    echo: fault::Echo::new(flight.bind(proof).end(Flow::Last)),
                    result,
                }
            }
            Shape::Read(proof) => {
                let result = match self.parts.bytes() {
                    Ok(result) => result,
                    Err(cause) => return Err(self.reject_bound(flight, cause)),
                };
                io::Reclaimed::Read {
                    echo: fault::Echo::new(flight.bind(proof).end(Flow::Last)),
                    result,
                }
            }
            Shape::Connect(proof) => {
                let result = match self.parts.unit() {
                    Ok(result) => result,
                    Err(cause) => return Err(self.reject_bound(flight, cause)),
                };
                io::Reclaimed::Connect {
                    echo: fault::Echo::new(flight.bind(proof).end(Flow::Last)),
                    result: result.map_err(connect::Error::Connect),
                }
            }
            Shape::Sync(proof) => {
                let result = match self.parts.unit() {
                    Ok(result) => result,
                    Err(cause) => return Err(self.reject_bound(flight, cause)),
                };
                io::Reclaimed::Sync {
                    echo: fault::Echo::new(flight.bind(proof).end(Flow::Last)),
                    result,
                }
            }
            Shape::Tuning(proof) => {
                let result = match self.parts.unit() {
                    Ok(result) => result,
                    Err(cause) => return Err(self.reject_bound(flight, cause)),
                };
                io::Reclaimed::Tuning {
                    echo: fault::Echo::new(flight.bind(proof).end(Flow::Last)),
                    result,
                }
            }
        };
        life.report.report(report);
        Ok(())
    }

    pub(crate) fn resolve<'event>(
        &mut self,
        flight: flight::Complete<'d>,
        output: slot::raw::Vacant<'event, Event<'d>>,
    ) -> Result<slot::Occupied<'event, Event<'d>>, fault::Fault> {
        let event = match flight.kind().into() {
            Shape::Socket(proof) => {
                if let Err(cause) = self.parts.plain() {
                    return Err(self.reject_bound(flight, cause));
                }
                let creation = match Self::creation(&flight, proof) {
                    Ok(creation) => creation,
                    Err(cause) => return Err(self.reject_bound(flight, cause)),
                };
                let outcome = match self.parts.outcome.unit() {
                    Ok(outcome) => outcome,
                    Err(cause) => return Err(self.reject_bound(flight, Violation::Outcome(cause))),
                };
                let driver = flight.driver();
                let target = flight.bind(proof).complete();
                match outcome {
                    Ok(()) => outputs::socket(target, creation, driver),
                    Err(errno) => {
                        driver.descriptors().fail_create(creation);
                        outputs::socket_error(
                            target,
                            Create::from_native(socket::Create::socket(errno)),
                        )
                    }
                }
            }
            Shape::Open(proof) => {
                if let Err(cause) = self.parts.plain() {
                    return Err(self.reject_bound(flight, cause));
                }
                // SAFETY: this selected original flight owns this native open result.
                // This branch consumes the flight once and never decodes that result again.
                let opened =
                    match unsafe { <Backend as file::raw::Completion>::open(self.parts.outcome) } {
                        Ok(opened) => opened,
                        Err(cause) => return Err(self.reject_bound(flight, Violation::Outcome(Returned::invalid(cause)))),
                    };
                let target = flight.bind(proof).complete();
                match opened {
                    Ok(fd) => outputs::opened(target, fd),
                    Err(errno) => outputs::open_failed(target, errno),
                }
            }
            Shape::Accept(proof) => {
                let outcome = match self.accepting(&flight) {
                    Ok(outcome) => outcome,
                    Err(cause) => return Err(self.reject_bound(flight, cause)),
                };
                let flow = self.parts.flow();
                let driver = flight.driver();
                let target = flight.bind(proof).settle(flow);
                match outcome {
                    Ok(accepted) => outputs::accepted(target, accepted, flow, driver),
                    Err(errno) => outputs::accept_error(target, errno, flow),
                }
            }
            Shape::Recv(proof) => {
                let flow = self.parts.flow();
                let outcome = match self.parts.outcome.decode() {
                    Decode::Value(value) if value.get() != 0 => {
                        return event::received(self, flight, proof, transfer::Len::from_bound(value), output);
                    }
                    Decode::Value(_) if self.buffer.is_none() => Ok(()),
                    Decode::Value(value) => return Err(self.reject_bound(flight, Violation::Outcome(Returned::value(value)))),
                    Decode::Error(errno) => {
                        if self.buffer.is_some() {
                            return Err(self.reject_bound(flight, Violation::Buffer));
                        }
                        Err(errno)
                    }
                    Decode::Invalid(invalid) => {
                        return Err(self.reject_bound(flight, Violation::Outcome(Returned::invalid(invalid))));
                    }
                };
                let driver = flight.driver();
                return Ok(output.insert(Completion::control(
                    flight.bind(proof).settle(flow),
                    outcome,
                    flow,
                    driver,
                )));
            },
            Shape::Send(proof) => {
                let value = match self.parts.bytes() {
                    Ok(value) => value,
                    Err(cause) => return Err(self.reject_bound(flight, cause)),
                };
                outputs::sent(flight.bind(proof).complete(), value)
            }
            Shape::SendOwned(proof) => {
                let value = match self.parts.bytes() {
                    Ok(value) => value,
                    Err(cause) => return Err(self.reject_bound(flight, cause)),
                };
                Kind::SendOwned(flight.bind(proof).owned(value)).into()
            }
            Shape::Write(proof) => {
                let value = match self.parts.bytes() {
                    Ok(value) => value,
                    Err(cause) => return Err(self.reject_bound(flight, cause)),
                };
                outputs::written(flight.bind(proof).complete(), value)
            }
            Shape::Read(proof) => {
                let value = match self.parts.bytes() {
                    Ok(value) => value,
                    Err(cause) => return Err(self.reject_bound(flight, cause)),
                };
                outputs::read(flight.bind(proof).complete(), value)
            }
            Shape::Connect(proof) => {
                let value = match self.parts.unit() {
                    Ok(value) => value,
                    Err(cause) => return Err(self.reject_bound(flight, cause)),
                };
                outputs::connected(
                    flight.bind(proof).complete(),
                    value.map_err(connect::Error::Connect),
                )
            }
            Shape::Sync(proof) => {
                let value = match self.parts.unit() {
                    Ok(value) => value,
                    Err(cause) => return Err(self.reject_bound(flight, cause)),
                };
                outputs::synced(flight.bind(proof).complete(), value)
            }
            Shape::Tuning(proof) => {
                let value = match self.parts.unit() {
                    Ok(value) => value,
                    Err(cause) => return Err(self.reject_bound(flight, cause)),
                };
                Kind::Tuning((flight.bind(proof), value).into()).into()
            }
        };
        Ok(output.insert(event))
    }

    fn creation(
        flight: &flight::Complete<'d>,
        proof: kind::Witness<kind::Socket>,
    ) -> Result<domain::Creation, Violation> {
        flight
            .driver()
            .descriptors()
            .creation(flight.target(proof))
            .ok_or(Violation::Slot)
    }

    fn accepting(
        &self,
        flight: &flight::Complete<'d>,
    ) -> Result<Result<handles::Accepted, dope_sys::Errno>, Violation> {
        if self.buffer.is_some() {
            return Err(Violation::Buffer);
        }
        let outcome = match self.parts.outcome.decode() {
            Decode::Value(value) => {
                let slot = SlotIndex::try_from(value.get()).map_err(Violation::SlotIndex)?;
                let end = flight.driver().descriptors().domain().accept_cap();
                Ok(handles::Accepted::try_from((slot, end)).map_err(Violation::Descriptor)?)
            }
            Decode::Error(errno) => Err(errno),
            Decode::Invalid(invalid) => return Err(Violation::Outcome(Returned::invalid(invalid))),
        };
        Ok(outcome)
    }

    pub(crate) fn tuning<'event>(
        &self,
        state: Occupied<'_>,
        drain: flight::Drain<'d>,
        control: route::Control,
        output: slot::raw::Vacant<'event, io::Event<'d>>,
    ) -> Result<slot::Occupied<'event, io::Event<'d>>, fault::Fault> {
        let outcome = self.parts.tuning_value(&state, control)?;
        let target = state.target();
        let Some(flight) = drain.bind(target) else {
            state.clear();
            let echo = fault::Echo::new(target);
            return Err(self.parts.reject(
                fault::Subject::Tuning { echo, control },
                fault::Violation::Stale(echo),
            ));
        };
        let observed = flight.kind();
        let event = match observed.into() {
            Shape::Connect(proof) => {
                let failed = state.option_failed();
                state.clear();
                outputs::connected(
                    flight.bind(proof).complete(),
                    outcome
                        .map(|_| ())
                        .map_err(|errno| super::classify(errno, failed)),
                )
            }
            Shape::Tuning(proof) => {
                state.clear();
                Kind::Tuning(tuning::Completion::from_value(
                    flight.bind(proof),
                    outcome,
                ))
                .into()
            }
            _ => {
                state.clear();
                let echo = fault::Echo::new(flight.end(Flow::Last));
                return Err(self.parts.reject(
                    fault::Subject::Tuning { echo, control },
                    fault::Violation::Tuning(observed),
                ));
            }
        };
        Ok(output.insert(event))
    }

    fn retire(&self, echo: retire::Echo<'_>) -> Poll<()> {
        use host::Echo as _;
        if self.parts.is_plain() && self.parts.outcome.is_zero() {
            echo.complete();
            Poll::Ready(())
        } else {
            echo.retry();
            Poll::Pending
        }
    }

    fn reject_raw(&self, local: &Local<'d>, cause: Raw) -> fault::Fault {
        use host::Echo as _;
        let retire = local.driver.descriptors().retirement();
        let closed = match self.parts.token.closed() {
            Some(returned) => retire.bind(returned),
            None => host::Closed::Missing,
        };
        match closed {
            host::Closed::Ready(echo) => {
                match self.retire(echo) {
                    Poll::Ready(()) | Poll::Pending => self.parts.reject(fault::Subject::Unbound, Violation::Raw(cause)),
                }
            }
            host::Closed::Class {
                echo,
                expected,
                observed,
            } => {
                echo.retry();
                self.parts.reject(
                    fault::Subject::Unbound,
                    Violation::RawClass {
                        cause,
                        expected,
                        observed,
                    },
                )
            }
            host::Closed::Missing => self.parts.reject(fault::Subject::Unbound, Violation::Raw(cause)),
        }
    }

    pub(crate) fn returned(
        &self,
        returned: retire::Returned,
        local: &Local<'d>,
    ) -> Result<(), fault::Fault> {
        use host::Echo as _;
        let drain = flight::Drain::new(local.flights, local.driver);
        match drain.retired(returned) {
            host::Closed::Ready(echo) => {
                match self.retire(echo) {
                    Poll::Ready(()) => Ok(()),
                    Poll::Pending => Err(self.parts.reject(fault::Subject::Unbound, Violation::Close)),
                }
            }
            host::Closed::Class {
                echo,
                expected,
                observed,
            } => {
                echo.retry();
                Err(self.parts.reject(
                    fault::Subject::Unbound,
                    Violation::Class { expected, observed },
                ))
            }
            host::Closed::Missing => Err(self.parts.unbound()),
        }
    }

    pub(crate) fn cancel(
        &self,
        state: &mut Tuning,
        cancel: host::Cancel<flight::raw::Echo, Tune>,
    ) -> Result<(), fault::Fault> {
        use token::Tuning as _;
        let subject = match &cancel {
            host::Cancel::Flight(echo) => fault::Subject::CancelFlight(fault::Echo::new(*echo)),
            host::Cancel::Tuning(tune) => fault::Subject::CancelTuning(tune.slot()),
        };
        if !self.parts.is_plain() {
            return Err(self.parts.reject(subject, Violation::Control));
        }
        let outcome = self.parts.outcome;
        if outcome.is_error()
            && let host::Cancel::Tuning(tune) = &cancel
        {
            Table::retry_cancel(state, tune.slot().raw());
        }
        match outcome.canceled() {
            Ok(()) => Ok(()),
            Err(cause) => Err(self.parts.reject(subject, Violation::Outcome(cause))),
        }
    }

    pub(crate) fn reject_bound(
        &self,
        flight: flight::Complete<'d>,
        cause: Violation,
    ) -> fault::Fault {
        let target = flight.settle(self.parts.flow()).into_token();
        self.parts.reject(fault::Subject::Target(target), cause)
    }
}
