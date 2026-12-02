use dope_sys::{
    Errno,
    io::{
        fd::Fd,
        file,
        reactor::complete::{Decode, Outcome as _},
        socket,
    },
    kernel::Returned as _,
    table::token::host::Flight as _,
};

use crate::{
    Backend,
    driver::{
        life::Lifecycle,
        result::poll::fault::{self, Violation},
        retained::flight,
        route::{indices::SlotIndex, kind, kind::Shape},
    },
    io::{
        self, Event,
        event::{
            Kind,
            batch::Flow,
            net::{accept, connect, recv::Completion},
        },
        fd::{domain, handles},
        outputs,
        socket::Create,
        transfer,
    },
    ring::cqe::{Envelope, Returned},
};

impl<'d> Envelope<'d> {
    pub(crate) fn resolve<'event>(
        &mut self,
        flight: flight::Complete<'d>,
        output: o3::mem::slot::raw::Vacant<'event, Event<'d>>,
    ) -> Result<o3::mem::slot::Occupied<'event, Event<'d>>, fault::Fault> {
        let event = match flight.kind().into() {
            Shape::Socket(proof) => {
                if let Err(cause) = self.plain() {
                    return Err(self.reject_flight(flight, cause));
                }
                let creation = match Self::creation(&flight, proof) {
                    Ok(creation) => creation,
                    Err(cause) => return Err(self.reject_flight(flight, cause)),
                };
                let outcome = match self.parts.outcome.unit() {
                    Ok(outcome) => outcome,
                    Err(cause) => return Err(self.invalid(flight, cause)),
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
                if let Err(cause) = self.plain() {
                    return Err(self.reject_flight(flight, cause));
                }
                // SAFETY: this selected original flight owns this native open result.
                // This branch consumes the flight once and never decodes that result again.
                let opened =
                    match unsafe { <Backend as file::raw::Completion>::open(self.parts.outcome) } {
                        Ok(opened) => opened,
                        Err(cause) => return Err(self.invalid(flight, Returned::invalid(cause))),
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
                    Err(cause) => return Err(self.reject_flight(flight, cause)),
                };
                let flow = self.flow();
                let driver = flight.driver();
                let target = flight.bind(proof).settle(flow);
                match outcome {
                    Ok(accepted) => outputs::accepted(target, accepted, flow, driver),
                    Err(errno) => outputs::accept_error(target, errno, flow),
                }
            }
            Shape::Recv(proof) => return self.recv(flight, proof, output),
            Shape::Send(proof) => {
                let value = match self.bytes() {
                    Ok(value) => value,
                    Err(cause) => return Err(self.reject_flight(flight, cause)),
                };
                outputs::sent(flight.bind(proof).complete(), value)
            }
            Shape::SendOwned(proof) => {
                let value = match self.bytes() {
                    Ok(value) => value,
                    Err(cause) => return Err(self.reject_flight(flight, cause)),
                };
                Kind::SendOwned(flight.bind(proof).owned(value)).into()
            }
            Shape::Write(proof) => {
                let value = match self.bytes() {
                    Ok(value) => value,
                    Err(cause) => return Err(self.reject_flight(flight, cause)),
                };
                outputs::written(flight.bind(proof).complete(), value)
            }
            Shape::Read(proof) => {
                let value = match self.bytes() {
                    Ok(value) => value,
                    Err(cause) => return Err(self.reject_flight(flight, cause)),
                };
                outputs::read(flight.bind(proof).complete(), value)
            }
            Shape::Connect(proof) => {
                let value = match self.unit() {
                    Ok(value) => value,
                    Err(cause) => return Err(self.reject_flight(flight, cause)),
                };
                outputs::connected(
                    flight.bind(proof).complete(),
                    value.map_err(connect::Error::Connect),
                )
            }
            Shape::Sync(proof) => {
                let value = match self.unit() {
                    Ok(value) => value,
                    Err(cause) => return Err(self.reject_flight(flight, cause)),
                };
                outputs::synced(flight.bind(proof).complete(), value)
            }
            Shape::Tuning(proof) => {
                let value = match self.unit() {
                    Ok(value) => value,
                    Err(cause) => return Err(self.reject_flight(flight, cause)),
                };
                Kind::Tuning((flight.bind(proof), value).into()).into()
            }
        };
        Ok(output.insert(event))
    }

    pub(super) fn reclaim_flight(
        &mut self,
        lifecycle: &mut Lifecycle<'d, impl io::Report>,
        flight: flight::Complete<'d>,
    ) -> Result<(), fault::Fault> {
        let report = match flight.kind().into() {
            Shape::Socket(proof) => return self.drop_socket(lifecycle, flight, proof),
            Shape::Open(proof) => return self.drop_open(lifecycle, flight, proof),
            Shape::Accept(proof) => return self.drop_accept(lifecycle, flight, proof),
            Shape::Recv(proof) => return self.drop_recv(lifecycle, flight, proof),
            Shape::Send(_) | Shape::SendOwned(_) => {
                let result = match self.bytes() {
                    Ok(result) => result,
                    Err(cause) => return Err(self.reject_flight(flight, cause)),
                };
                io::Reclaimed::Send {
                    echo: fault::Echo::new(flight.end(Flow::Last)),
                    result,
                }
            }
            Shape::Write(proof) => {
                let result = match self.bytes() {
                    Ok(result) => result,
                    Err(cause) => return Err(self.reject_flight(flight, cause)),
                };
                io::Reclaimed::Write {
                    echo: fault::Echo::new(flight.bind(proof).end(Flow::Last)),
                    result,
                }
            }
            Shape::Read(proof) => {
                let result = match self.bytes() {
                    Ok(result) => result,
                    Err(cause) => return Err(self.reject_flight(flight, cause)),
                };
                io::Reclaimed::Read {
                    echo: fault::Echo::new(flight.bind(proof).end(Flow::Last)),
                    result,
                }
            }
            Shape::Connect(proof) => {
                let result = match self.unit() {
                    Ok(result) => result,
                    Err(cause) => return Err(self.reject_flight(flight, cause)),
                };
                io::Reclaimed::Connect {
                    echo: fault::Echo::new(flight.bind(proof).end(Flow::Last)),
                    result: result.map_err(connect::Error::Connect),
                }
            }
            Shape::Sync(proof) => {
                let result = match self.unit() {
                    Ok(result) => result,
                    Err(cause) => return Err(self.reject_flight(flight, cause)),
                };
                io::Reclaimed::Sync {
                    echo: fault::Echo::new(flight.bind(proof).end(Flow::Last)),
                    result,
                }
            }
            Shape::Tuning(proof) => {
                let result = match self.unit() {
                    Ok(result) => result,
                    Err(cause) => return Err(self.reject_flight(flight, cause)),
                };
                io::Reclaimed::Tuning {
                    echo: fault::Echo::new(flight.bind(proof).end(Flow::Last)),
                    result,
                }
            }
        };
        lifecycle.report.report(report);
        Ok(())
    }

    pub(crate) fn reject_flight(
        &self,
        flight: flight::Complete<'d>,
        cause: Violation,
    ) -> fault::Fault {
        let target = flight.settle(self.flow()).into_token();
        self.reject(fault::Subject::Target(target), cause)
    }

    fn invalid(&self, flight: flight::Complete<'d>, cause: Returned) -> fault::Fault {
        self.reject_flight(flight, Violation::Outcome(cause))
    }

    fn bytes(&self) -> Result<Result<transfer::Len, Errno>, Violation> {
        self.plain()?;
        Ok(self
            .parts
            .outcome
            .bytes()
            .map_err(Violation::Outcome)?
            .map(transfer::Len::from_bound))
    }

    fn unit(&self) -> Result<Result<(), Errno>, Violation> {
        self.plain()?;
        self.parts.outcome.unit().map_err(Violation::Outcome)
    }

    fn plain(&self) -> Result<(), Violation> {
        if !self.is_plain() {
            return Err(Violation::Result);
        }
        Ok(())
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

    fn recv<'event>(
        &mut self,
        flight: flight::Complete<'d>,
        proof: kind::Witness<kind::Recv>,
        output: o3::mem::slot::raw::Vacant<'event, Event<'d>>,
    ) -> Result<o3::mem::slot::Occupied<'event, Event<'d>>, fault::Fault> {
        let flow = self.flow();
        let outcome = match self.parts.outcome.decode() {
            Decode::Value(value) if value.get() != 0 => {
                return self.received(flight, proof, transfer::Len::from_bound(value), output);
            }
            Decode::Value(_) if self.buffer.is_none() => Ok(()),
            Decode::Value(value) => return Err(self.invalid(flight, Returned::value(value))),
            Decode::Error(errno) => {
                if self.buffer.is_some() {
                    return Err(self.reject_flight(flight, Violation::Buffer));
                }
                Err(errno)
            }
            Decode::Invalid(invalid) => {
                return Err(self.invalid(flight, Returned::invalid(invalid)));
            }
        };
        let driver = flight.driver();
        Ok(output.insert(Completion::control(
            flight.bind(proof).settle(flow),
            outcome,
            flow,
            driver,
        )))
    }

    fn drop_socket(
        &mut self,
        lifecycle: &mut Lifecycle<'d, impl io::Report>,
        flight: flight::Complete<'d>,
        proof: kind::Witness<kind::Socket>,
    ) -> Result<(), fault::Fault> {
        let outcome = match self.unit() {
            Ok(outcome) => outcome,
            Err(cause) => return Err(self.reject_flight(flight, cause)),
        };
        let creation = match Self::creation(&flight, proof) {
            Ok(creation) => creation,
            Err(cause) => return Err(self.reject_flight(flight, cause)),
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
        lifecycle.report.report(io::Reclaimed::Socket {
            echo,
            slot: slot.physical(),
            result: result.map_err(Create::from_native),
            close: None,
        });
        Ok(())
    }

    fn drop_open(
        &mut self,
        lifecycle: &mut Lifecycle<'d, impl io::Report>,
        flight: flight::Complete<'d>,
        proof: kind::Witness<kind::Open>,
    ) -> Result<(), fault::Fault> {
        if let Err(cause) = self.plain() {
            return Err(self.reject_flight(flight, cause));
        }
        // SAFETY: this selected original flight owns this native open result;
        // the same branch consumes both the result and its flight exactly once.
        let opened = match unsafe { <Backend as file::raw::Completion>::open(self.parts.outcome) } {
            Ok(opened) => opened,
            Err(cause) => return Err(self.invalid(flight, Returned::invalid(cause))),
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
            let cause = self.reject(subject, Violation::Cleanup(errno));
            lifecycle.report.report(report);
            return Err(cause);
        }
        lifecycle.report.report(report);
        Ok(())
    }

    fn drop_accept(
        &mut self,
        lifecycle: &mut Lifecycle<'d, impl io::Report>,
        flight: flight::Complete<'d>,
        proof: kind::Witness<kind::Accept>,
    ) -> Result<(), fault::Fault> {
        let outcome = match self.accepting(&flight) {
            Ok(outcome) => outcome,
            Err(cause) => return Err(self.reject_flight(flight, cause)),
        };
        let flow = self.flow();
        let driver = flight.driver();
        let echo = fault::Echo::new(flight.bind(proof).end(flow));
        let result = outcome
            .map(|accepted| driver.descriptors().abandon(accepted))
            .map_err(accept::Failure::from);
        lifecycle
            .report
            .report(io::Reclaimed::Accept { echo, result, flow });
        Ok(())
    }

    fn drop_recv(
        &mut self,
        lifecycle: &mut Lifecycle<'d, impl io::Report>,
        flight: flight::Complete<'d>,
        proof: kind::Witness<kind::Recv>,
    ) -> Result<(), fault::Fault> {
        let empty = self.buffer.is_none();
        let outcome = match self.parts.outcome.decode() {
            Decode::Value(value) => {
                if (value.get() == 0) != empty {
                    return Err(self.reject_flight(flight, Violation::Buffer));
                }
                Ok(value)
            }
            Decode::Error(errno) => {
                if !empty {
                    return Err(self.reject_flight(flight, Violation::Buffer));
                }
                Err(errno)
            }
            Decode::Invalid(invalid) => {
                return Err(self.invalid(flight, Returned::invalid(invalid)));
            }
        };
        let flow = self.flow();
        let echo = fault::Echo::new(flight.bind(proof).end(flow));
        let result = outcome.map(|value| value.get() as usize);
        if let Some(buffer) = self.buffer.take() {
            buffer.release(&mut lifecycle.local);
        }
        lifecycle
            .report
            .report(io::Reclaimed::Recv { echo, result, flow });
        Ok(())
    }
}
