use crate::{
    Fault, Observed, Occupied, Token,
    driver::{
        Invariant,
        retained::flight::{self, Complete},
        route::{Control, indices::SlotIndex},
    },
    io::{
        event::{
            Dispatch, Entry, Item, Kind,
            net::{accept, socket},
        },
        fd::{access::Access, domain::Creation, handles::Accepted},
        transfer::Len,
    },
    ring::{
        Decoded, Engine, Grant, Violation,
        parts::Parts,
        sealed::{Receipt, owned},
        tuning,
    },
};
use dope_sys::{
    Errno,
    engine::{Local, Port, admit},
    io::{
        reactor::{
            complete::{Decode, Dequeued, flags::Flow},
            event::{Connect, fault, kind, kind::Native},
        },
        socket::Create,
    },
    ring::cqe::{
        flags::Flags,
        outcome::{Outcome, Returned},
    },
    table::token::Codec as _,
};
use o3::{buffer::storage::provided, mem::slot};
use std::os::fd::OwnedFd;

pub(super) mod actions;
pub(super) mod reclaim;
use actions::Selection;

type ByteEntry<'d, K> = Entry<'d, K, Result<Len, Errno>>;

pub(super) struct Packet {
    pub(super) parts: Parts,
    local: Option<Dequeued<<crate::Ring as Port<Token>>::Extra>>,
}

pub(super) struct Opened(Outcome);

impl Opened {
    pub(super) fn outcome(self) -> Outcome {
        self.0
    }
}

pub(super) struct Rejected<'p, 'd> {
    packet: slot::Occupied<'p, Packet>,
    key: flight::Echo,
    _driver: Invariant<'d>,
}

impl<'d> Rejected<'_, 'd> {
    pub(super) fn key(&self) -> flight::Echo {
        self.key
    }

    pub(super) fn producer(&self) -> Option<Native> {
        self.packet.parts.raw.token.producer()
    }

    pub(super) fn flow(&self) -> Flow {
        self.packet.parts.flow()
    }

    pub(super) fn opened(mut self) -> Decoded<OwnedFd> {
        self.packet.get_mut().opened()
    }

    pub(super) fn accepting(
        mut self,
        fds: &Access<'d>,
    ) -> Result<Result<Accepted, accept::Failure>, Violation> {
        self.packet.get_mut().accepting(fds)
    }
}

pub(super) struct Bound<'p, 'd, K = Native> {
    packet: slot::Occupied<'p, Packet>,
    flight: Complete<'d>,
    kind: K,
}

pub(super) trait FileKind: kind::Flight {}

impl FileKind for kind::Open {}
impl FileKind for kind::AcceptFd {}

impl<'d, K: FileKind> Bound<'_, 'd, kind::Witness<K>> {
    fn opened(mut self) -> Result<(Complete<'d>, Flow, Result<OwnedFd, Errno>), Fault> {
        let file = match self.packet.get_mut().opened() {
            Ok(value) => value,
            Err(cause) => return Err(self.packet.parts.reject_bound(self.flight, cause)),
        };
        Ok((self.flight, self.packet.parts.flow(), file))
    }
}

pub(super) struct Removed<'event>(slot::Occupied<'event, Packet>);

impl Removed<'_> {
    pub(super) fn is_reclaim(&self) -> bool {
        matches!(self.0.local, Some(Dequeued::Reclaim(_)))
    }
}

impl Packet {
    pub(super) fn next<'event>(
        output: slot::Vacant<'event, Self>,
        backend: &mut Engine,
    ) -> Result<Option<Option<Removed<'event>>>, crate::Reject> {
        let (ring, tuning, auth) = backend.split();
        let tune = match tuning.next(ring.submission())? {
            Some(tuning::Ready::Cancelled(tune)) => tune,
            Some(tuning::Ready::Submit(vacant, entry, tune)) => {
                let grant = Grant(vacant, Token::tuning(tune), entry);
                admit::Service::defer(auth.issue(grant));
                return Ok(Some(None));
            }
            None => return Ok(Self::queued(output, backend).map(Some)),
        };
        let raw = Observed::new(
            Token::tuning(tune),
            Outcome::from_error(Errno::CANCELED),
            Flags::new(0),
        );
        Ok(Some(Some(Removed(output.insert(Self {
            parts: Parts { raw },
            local: None,
        })))))
    }

    pub(super) fn queued<'event>(
        output: slot::Vacant<'event, Self>,
        backend: &mut Engine,
    ) -> Option<Removed<'event>> {
        let receipt = backend.ring.pop()?;
        Some(Removed(output.insert(Self {
            parts: Parts {
                raw: receipt.raw.into_parts(),
            },
            local: receipt.local,
        })))
    }
}

impl<'d> Bound<'_, 'd> {
    pub(super) fn resolve<'event>(
        self,
        selected: &mut Selection<'d>,
        fds: &Access<'d>,
        output: slot::Vacant<'event, Kind<'d>>,
    ) -> Result<slot::Occupied<'event, Kind<'d>>, Fault> {
        let Self {
            mut packet,
            flight,
            kind,
        } = self;
        Ok(match kind.into() {
            kind::Shape::Socket(proof) => {
                let creation = match fds.creation(flight.target(proof)) {
                    Some(creation) => creation,
                    None => return Err(packet.parts.reject_bound(flight, fault::Violation::Slot)),
                };
                let outcome = match packet.get_mut().created(&creation) {
                    Ok(outcome) => outcome,
                    Err(cause) => {
                        fds.fail_create(creation);
                        return Err(packet.parts.reject_bound(flight, cause));
                    }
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
                    kind: proof,
                }
                .opened()?;
                let entry = Entry::new(flight, proof, flow);
                output.insert(Kind::Open(entry.with_value(value)))
            }
            kind::Shape::AcceptFd(proof) => {
                let (flight, flow, value) = Bound {
                    packet,
                    flight,
                    kind: proof,
                }
                .opened()?;
                let entry = Entry::new(flight, proof, flow);
                output.insert(Kind::AcceptFd(entry.with_value(Item::new(flow, value))))
            }
            kind::Shape::Accept(proof) => {
                let value = match packet.get_mut().accepting(fds) {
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
                        let Some(buffer) = selected.0.take() else {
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
                        return match Entry::received(flight, proof, flow, buffer, output) {
                            Ok(output) => Ok(output),
                            Err((flight, buffer, _)) => {
                                selected.0 = Some(buffer);
                                Err(packet.parts.reject_bound(
                                    flight,
                                    fault::Violation::BufferLength {
                                        actual: len,
                                        capacity: driver.layout().buffer_len(),
                                    },
                                ))
                            }
                        };
                    }
                    Decode::Value(_) if selected.0.is_none() => Ok(()),
                    Decode::Value(value) => {
                        return Err(packet.parts.reject_bound(
                            flight,
                            fault::Violation::Outcome(Returned::value(value)),
                        ));
                    }
                    Decode::Error(errno) => {
                        if selected.0.is_some() {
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
            kind::Shape::Write(proof) => output.insert(Kind::Write(packet.bytes(flight, proof)?)),
            kind::Shape::Read(proof) => output.insert(Kind::Read(packet.bytes(flight, proof)?)),
            kind::Shape::Connect(proof) => {
                let value = match packet.parts.unit() {
                    Ok(value) => value,
                    Err(cause) => return Err(packet.parts.reject_bound(flight, cause)),
                };
                let entry = Entry::new(flight, proof, Flow::Last);
                output.insert(Kind::Connect(
                    entry.with_value(value.map_err(Connect::Connect)),
                ))
            }
            kind::Shape::Poll(proof) => {
                let value = match packet.parts.poll() {
                    Ok(value) => value,
                    Err(cause) => return Err(packet.parts.reject_bound(flight, cause)),
                };
                let entry = Entry::new(flight, proof, Flow::Last);
                output.insert(Kind::Poll(entry.with_value(value)))
            }
            kind::Shape::Sync(proof) => {
                let value = match packet.parts.unit() {
                    Ok(value) => value,
                    Err(cause) => return Err(packet.parts.reject_bound(flight, cause)),
                };
                let entry = Entry::new(flight, proof, Flow::Last);
                output.insert(Kind::Sync(entry.with_value(value)))
            }
            kind::Shape::Tuning(proof) => {
                let value = match packet.parts.unit() {
                    Ok(Ok(())) => Ok(0),
                    Ok(Err(error)) => Err(error),
                    Err(cause) => return Err(packet.parts.reject_bound(flight, cause)),
                };
                let entry = Entry::new(flight, proof, Flow::Last);
                output.insert(Kind::Tuning(entry.with_value(value)))
            }
        })
    }
}

impl Packet {
    fn bytes<'d, K: kind::Flight>(
        &self,
        flight: Complete<'d>,
        proof: kind::Witness<K>,
    ) -> Result<ByteEntry<'d, K>, Fault> {
        let value = match self.parts.bytes() {
            Ok(value) => value,
            Err(cause) => return Err(self.parts.reject_bound(flight, cause)),
        };
        Ok(Entry::new(flight, proof, Flow::Last).with_value(value))
    }

    fn local(&mut self) -> Option<Local> {
        self.local.take().map(Dequeued::into_value)
    }

    fn opened(&mut self) -> Decoded<OwnedFd> {
        match self.local() {
            Some(Local::File(file)) => Ok(Ok(file)),
            None => owned::decode(Opened(self.parts.raw.outcome)),
            Some(Local::Packet) => match self.parts.raw.outcome.decode() {
                Decode::Error(errno) => Ok(Err(errno)),
                _ => Err(fault::Violation::Result),
            },
            Some(_) => Err(fault::Violation::Result),
        }
    }

    pub(super) fn created(&mut self, creation: &Creation) -> Result<Result<(), Create>, Violation> {
        use dope_sys::table::Install;
        match self.local() {
            None | Some(Local::Packet) => Ok(self.parts.unit()?.map_err(Create::socket)),
            Some(Local::Socket(slot, result)) if slot == <[u8; 3]>::from(*creation.as_ref()) => {
                Ok(result)
            }
            Some(Local::Install(slot, cause)) if slot == <[u8; 3]>::from(*creation.as_ref()) => {
                let index = SlotIndex::try_from(match cause {
                    Install::Index(index) | Install::Occupied(index) => index,
                })
                .map_err(fault::Violation::SlotIndex)?;
                Err(fault::Violation::Install(match cause {
                    Install::Index(_) => Install::Index(index),
                    Install::Occupied(_) => Install::Occupied(index),
                }))
            }
            Some(_) => Err(fault::Violation::Slot),
        }
    }

    fn accepting<'d>(
        &mut self,
        fds: &Access<'d>,
    ) -> Result<Result<Accepted, accept::Failure>, Violation> {
        match self.local() {
            Some(Local::Accept(error)) => return Ok(Err(error.into())),
            None | Some(Local::Packet) => {}
            Some(_) => return Err(fault::Violation::Result),
        }
        let outcome = match self.parts.raw.outcome.decode() {
            Decode::Value(value) => {
                let index =
                    SlotIndex::try_from(value.get()).map_err(fault::Violation::SlotIndex)?;
                Ok(Accepted::try_from((index, fds.domain().accept_cap()))
                    .map_err(fault::Violation::Descriptor)?)
            }
            Decode::Error(errno) => Err(errno.into()),
            Decode::Invalid(invalid) => {
                return Err(fault::Violation::Outcome(Returned::invalid(invalid)));
            }
        };
        Ok(outcome)
    }

    pub(super) fn tuning<'event, 'd>(
        &self,
        state: Occupied<'_>,
        flights: &flight::Installed<'d>,
        fds: &Access<'d>,
        control: Control,
        output: slot::Vacant<'event, Kind<'d>>,
    ) -> Result<Dispatch<'event, 'd>, Fault> {
        let outcome = self.parts.tuning_value(&state, control)?;
        let target = state.target();
        let driver = fds.as_ref();
        let receipt = Receipt {
            echo: target,
            _driver: driver.brand,
        };
        let Some(flight) = Complete::bind(flights, receipt, driver) else {
            state.clear();
            let echo = fault::Echo::new(target);
            return Err(self.parts.reject(
                fault::Subject::Tuning { echo, control },
                fault::Violation::Stale(echo),
            ));
        };
        Dispatch::tuned(flight, state, outcome, output).map_err(|(target, observed)| {
            let echo = fault::Echo::new(target);
            self.parts.reject(
                fault::Subject::Tuning { echo, control },
                fault::Violation::Tuning(observed),
            )
        })
    }

    fn ended<'d, V>(
        &self,
        flight: Complete<'d>,
        value: Result<V, Violation>,
    ) -> Result<(fault::Echo<flight::Echo>, V), Fault> {
        match value {
            Ok(value) => Ok((fault::Echo::new(flight.end(Flow::Last)), value)),
            Err(cause) => Err(self.parts.reject_bound(flight, cause)),
        }
    }
}

pub(crate) fn connected(state: Occupied<'_>, outcome: Result<u32, Errno>) -> Result<(), Connect> {
    let failed = state.is_failed();
    state.clear();
    match outcome {
        Err(errno) if failed => Err(Connect::Option(errno)),
        Err(errno) => Err(Connect::Connect(errno)),
        Ok(_) => Ok(()),
    }
}
