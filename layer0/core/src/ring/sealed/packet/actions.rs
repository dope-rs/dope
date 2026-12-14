use crate::{
    Backend, Fault, Reported,
    driver::{self, life::Lifecycle, receive, retained::flight, route::Route},
    io::{
        event::{Dispatch, Entry, Kind, net::socket},
        fd::access::Access,
        transfer::Len,
    },
    ring::{
        Engine, Pending,
        parts::Parts,
        sealed::{
            self,
            packet::{Bound, Output, Packet, reclaim},
        },
    },
};
use dope_sys::{
    Errno,
    io::{
        fd::Fd,
        reactor::{
            complete::{Decode, Dequeued, flags::Flow},
            event::{Connect, Reclaimed, Report, fault, kind, kind::Native},
        },
    },
    ring::cqe::outcome::Returned,
    table::token::{Decoded, host::Cancel},
};
use o3::{buffer::storage::provided, mem::slot};

pub(in crate::ring::sealed) enum Action<'event, 'd> {
    Emit(Dispatch<'event, 'd>),
    Control(Notice),
}

pub(in crate::ring::sealed) enum Notice {
    Empty,
    Shutdown,
    Settled,
}

pub(crate) struct Delivery<'event, 'd>(slot::Occupied<'event, Kind<'d>>, Route);

impl<'event, 'd> Delivery<'event, 'd> {
    pub(crate) fn into_parts(self) -> (slot::Occupied<'event, Kind<'d>>, Route) {
        (self.0, self.1)
    }
}

#[derive(Default)]
pub(super) struct Selection<'d>(pub(super) Option<Pending<'d, u32>>);

fn discard(
    life: &mut Lifecycle<'_, impl Report<Event = Reported>>,
    mut packet: Packet,
    key: flight::Echo,
) {
    let echo = fault::Echo::new(key);
    let flow = packet.parts.flow();
    let event = match packet.parts.raw.token.producer() {
        Some(Native::Open) => {
            let Ok(Ok(file)) = packet.opened() else {
                return;
            };
            Reclaimed::Open {
                echo,
                result: Ok(()),
                close: Some(<Backend as Fd>::close::<Errno>(file)),
                flow,
            }
        }
        Some(Native::Accept) => {
            let fds = life.local.driver.descriptors();
            let Ok(Ok(accepted)) = packet.accepting(&fds) else {
                return;
            };
            Reclaimed::Accept {
                echo,
                result: Ok(fds.abandon(accepted)),
                flow,
            }
        }
        _ => return,
    };
    life.report.report(event);
}

impl<'d> Selection<'d> {
    pub(super) fn release(&mut self, backend: &mut Engine, driver: &driver::Reference<'d>) {
        if let Some(buffer) = self.0.take() {
            backend.release(buffer);
            receive::release(*driver);
        }
    }

    fn select(
        &mut self,
        packet: &Packet,
        fds: &Access<'d>,
    ) -> Result<(), fault::Raw<receive::Selection>> {
        let parts = &packet.parts;
        if let Some(bid) = parts.raw.flags.meta().buffer() {
            let len = parts.raw.outcome.raw() as u32;
            // SAFETY: the original queue uniquely transfers this BID from its paired mapping.
            self.0 = Some(match unsafe { fds.as_ref().owners().select(bid.0, len) } {
                Ok(buffer) => buffer,
                Err(error) => {
                    return Err(fault::Raw::BufferIndex(error.into()));
                }
            });
        }
        if !parts.raw.flags.is_valid() {
            return Err(fault::Raw::Flags);
        }
        Ok(())
    }

    pub(super) fn route<'event, const RESUME: bool>(
        &mut self,
        mut packet: Packet,
        life: &mut Lifecycle<'d, impl Report<Event = Reported>>,
        output: impl Into<Output<'event, 'd>>,
    ) -> Result<Action<'event, 'd>, Fault>
    where
        'd: 'event,
    {
        let output = match packet.local {
            Some(Dequeued::Reclaim(_)) => None,
            _ => output.into(),
        };
        let fds = &life.local.driver.descriptors();
        let token = packet.parts.raw.token;
        if let Err(raw) = self.select(&packet, fds) {
            let cause = packet.parts.reject_raw(fds, raw);
            if let Decoded::Flight(key) = token.classify() {
                discard(life, packet, key);
            }
            return Err(cause);
        }
        let key = match token.classify() {
            Decoded::Flight(key) => key,
            Decoded::Framework(control) => {
                return sealed::frame::<RESUME>(life, &mut packet, control, output);
            }
            Decoded::Close(returned) => {
                packet.parts.returned(returned, fds, life.report)?;
                return Ok(Action::Control(Notice::Settled));
            }
            Decoded::CancelFlight(key) => {
                packet
                    .parts
                    .cancel(&mut life.local.backend.tuning, Cancel::Flight(key))?;
                return Ok(Action::Control(Notice::Settled));
            }
            Decoded::CancelTuning(tune) => {
                packet
                    .parts
                    .cancel(&mut life.local.backend.tuning, Cancel::Tuning(tune))?;
                return Ok(Action::Control(Notice::Settled));
            }
            Decoded::Invalid => return Err(packet.parts.unbound()),
        };
        let Some(flight) = sealed::bind(&life.local, key) else {
            let fault = packet.parts.unbound();
            discard(life, packet, key);
            return Err(fault);
        };
        let (kind, route) = flight.routing();
        let cause = match token.producer() {
            Some(observed) if observed != kind => {
                let fault = packet.parts.reject(
                    fault::Subject::Unbound,
                    fault::Violation::Operation {
                        expected: kind,
                        observed,
                    },
                );
                discard(life, packet, key);
                return Err(fault);
            }
            None if matches!(kind, Native::Open | Native::Accept) => {
                return Err(packet.parts.unbound());
            }
            Some(Native::Open) => packet.parts.plain().err(),
            Some(Native::Accept) if self.0.is_some() => Some(fault::Violation::Buffer),
            _ => None,
        };
        if let Some(cause) = cause {
            let raw = packet.parts.raw;
            discard(life, packet, key);
            return Err(Parts { raw }.reject_bound(flight, cause));
        }
        let Some(output) = output else {
            let bound = Bound {
                packet,
                flight,
                target: kind,
            };
            reclaim::complete::<RESUME>(life, bound, self)?;
            return Ok(Action::Control(Notice::Settled));
        };
        let event = 'delivery: {
            match kind.into() {
                kind::Shape::Socket(proof) => {
                    let (creation, outcome) = match packet.socket(fds, flight.target(proof)) {
                        Ok(created) => created,
                        Err(cause) => return Err(packet.parts.reject_bound(flight, cause)),
                    };
                    let entry = Entry::new(flight, proof, Flow::Last);
                    let value = match outcome {
                        Ok(()) => fds.created(creation),
                        Err(errno) => {
                            fds.fail_create(creation);
                            Err(socket::Failure::from(errno))
                        }
                    };
                    output.insert(Kind::Socket(entry.with_value(value)))
                }
                kind::Shape::Open(proof) => {
                    let (flight, flow, value) = Bound {
                        packet,
                        flight,
                        target: proof,
                    }
                    .opened()?;
                    let entry = Entry::new(flight, proof, flow);
                    output.insert(Kind::Open(entry.with_value(value)))
                }
                kind::Shape::Accept(proof) => {
                    let value = match packet.accepting(fds) {
                        Ok(value) => value,
                        Err(cause) => return Err(packet.parts.reject_bound(flight, cause)),
                    };
                    Kind::accepted(flight, proof, packet.parts.flow(), value, fds, output)
                }
                kind::Shape::Recv(proof) => {
                    let flow = packet.parts.flow();
                    let outcome = match packet.parts.raw.outcome.decode() {
                        Decode::Value(value) if value.get() != 0 => {
                            let len = Len::from(value);
                            let driver = fds.as_ref();
                            let Some(buffer) = self.0.take() else {
                                let owners = driver.owners();
                                let cause = if owners.is_full() {
                                    fault::Violation::Provided(provided::raw::Full {
                                        capacity: owners.capacity(),
                                    })
                                } else {
                                    fault::Violation::Buffer
                                };
                                return Err(packet.parts.reject_bound(flight, cause));
                            };
                            match Entry::received(flight, proof, flow, buffer, output) {
                                Ok(event) => break 'delivery event,
                                Err((flight, buffer, _)) => {
                                    self.0 = Some(buffer);
                                    return Err(packet.parts.reject_bound(
                                        flight,
                                        fault::Violation::BufferLength {
                                            actual: len,
                                            capacity: driver.layout().buffer_len(),
                                        },
                                    ));
                                }
                            };
                        }
                        Decode::Value(_) if self.0.is_none() => Ok(()),
                        Decode::Value(value) => {
                            return Err(packet.parts.reject_bound(
                                flight,
                                fault::Violation::Outcome(Returned::value(value)),
                            ));
                        }
                        Decode::Error(errno) => {
                            if self.0.is_some() {
                                return Err(packet
                                    .parts
                                    .reject_bound(flight, fault::Violation::Buffer));
                            }
                            Err(errno)
                        }
                        Decode::Invalid(invalid) => {
                            return Err(packet.parts.reject_bound(
                                flight,
                                fault::Violation::Outcome(Returned::invalid(invalid)),
                            ));
                        }
                    };
                    Kind::control(flight, proof, flow, outcome, fds.as_ref(), output)
                }
                kind::Shape::Send(proof) => match packet.parts.bytes() {
                    Ok(value) => {
                        let entry = Entry::new(flight, proof, Flow::Last);
                        output.insert(Kind::Send(entry.with_value(value)))
                    }
                    Err(cause) => return Err(packet.parts.reject_bound(flight, cause)),
                },
                kind::Shape::SendOwned(proof) => {
                    let value = match packet.parts.bytes() {
                        Ok(value) => value,
                        Err(cause) => return Err(packet.parts.reject_bound(flight, cause)),
                    };
                    output.insert(Kind::SendOwned(flight.owned(proof, value)))
                }
                kind::Shape::Write(proof) => {
                    output.insert(Kind::Write(packet.bytes(flight, proof)?))
                }
                kind::Shape::Read(proof) => output.insert(Kind::Read(packet.bytes(flight, proof)?)),
                kind::Shape::Connect(proof) => {
                    let outcome = packet
                        .parts
                        .unit()
                        .map(|value| value.map_err(Connect::Connect));
                    output.insert(packet.entry(flight, proof, outcome)?.into())
                }
                kind::Shape::Poll(proof) => {
                    output.insert(packet.entry(flight, proof, packet.parts.poll())?.into())
                }
                kind::Shape::Sync(proof) => {
                    output.insert(packet.entry(flight, proof, packet.parts.unit())?.into())
                }
                kind::Shape::Tuning(proof) => {
                    output.insert(packet.entry(flight, proof, packet.parts.unit())?.into())
                }
            }
        };
        Ok(Action::Emit(Delivery(event, route).into()))
    }
}
