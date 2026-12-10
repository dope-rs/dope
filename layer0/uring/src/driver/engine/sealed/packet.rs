use crate::{
    driver::{
        engine::{
            Decoded, Engine, NativeControl, NativeFault, NativeKey, NativeReturned, NativeSlot,
            Violation, parts::Parts, sealed::owned,
        },
        tuning::Progress as _,
    },
    reactor::cq::{flags::Flags, outcome::Outcome},
};
use dope_sys::{
    Errno,
    engine::{Mode, ring},
    io::{
        reactor::{
            complete::{Decode, flags::Flow},
            event::{self, Connect, Entry, Item, Kind, fault, kind},
        },
        socket::{self, option::tuning::Occupied},
    },
    memory::{self, buffer},
    table::{
        Slots, reclaim,
        token::{
            self, Codec as _,
            frame::{self, Decode as _},
            host,
        },
    },
};
use o3::{
    buffer::storage::provided::{self, native},
    mem::{quota, slot},
};
use std::{mem::MaybeUninit, ops::ControlFlow};

type ByteEntry<F, K> = Entry<F, K, Result<<F as host::Flight>::Length, Errno>>;
type Delivery<'event, 'd, F> =
    Option<Result<Option<event::raw::Delivery<'event, 'd, F>>, <F as host::Flight>::Fault>>;

pub(in crate::driver::engine) struct Packet<'d, C: ring::Context, B, F: host::Flight> {
    pub(super) parts: Parts<C, F>,
    pub(super) buffer: Option<native::raw::Pending<'d, B>>,
}

impl<'d, C, B, F, S, N, H, J, const OPTIONS: usize> Packet<'d, C, B, F>
where
    C: ring::Context<Tuning = crate::driver::raw::Table<NativeKey<C>, OPTIONS>>,
    B: native::raw::Context + 'd,
    NativeSlot<C>: TryFrom<u32>,
    F: host::Flight<Key = NativeKey<C>, Fault = NativeFault<C, F, S, N, H, J>>,
    F::Observation: for<'a> From<&'a crate::Observed<C::Token>>,
    F::AcceptFailure: From<Errno>,
    F::SocketFailure: From<socket::Create>,
    S: From<native::raw::Index>,
{
    pub(super) fn next<'event>(
        output: slot::raw::Vacant<'event, Self>,
        backend: &mut Engine<C>,
    ) -> Option<Option<slot::Occupied<'event, Self>>> {
        let (ring, tuning) = backend.split();
        let parts = match tuning.next(ring.submission()) {
            Some(Some(tune)) => crate::Observed::new(
                C::Token::tuning(tune),
                Outcome::from_error(Errno::CANCELED),
                Flags::new(0),
            ),
            Some(None) => return Some(None),
            None => ring.pop()?.into_parts(),
        };
        Some(Some(output.insert(Self {
            parts: parts.into(),
            buffer: None,
        })))
    }

    pub(super) fn admit<A, R>(&mut self, fds: &A) -> Result<(), F::Fault>
    where
        A: Slots<F, Index = NativeSlot<C>, Capacity = H> + AsRef<R>,
        A::Retirement: reclaim::Queue<Returned = NativeReturned<C>, Class = J>,
        R: buffer::Access<native::raw::Root<'d, B>, F::Exhausted, Capacity = N>,
    {
        if let Some(bid) = self.parts.raw.flags.meta().buffer() {
            // SAFETY: the original queue uniquely transfers this BID from its paired mapping.
            self.buffer = Some(match unsafe { fds.as_ref().owners().select(bid.0) } {
                Ok(buffer) => buffer,
                Err(error) => {
                    return Err(self
                        .parts
                        .reject_raw(fds, fault::Raw::BufferIndex(error.into())));
                }
            });
        }
        if !self.parts.raw.flags.is_valid() {
            return Err(self.parts.reject_raw(fds, fault::Raw::Flags));
        }
        Ok(())
    }

    pub(in crate::driver::engine) fn deliver<'event, Q, O, M, D, A, R>(
        loan: &mut super::Loan<'_, 'd, C, D, A, R>,
        take: quota::Take<'_>,
        status: &mut ControlFlow<()>,
        observer: &O,
        output: slot::raw::Vacant<'event, event::raw::Completion<'d, F>>,
    ) -> Delivery<'event, 'd, F>
    where
        D: host::raw::Drain<Key = NativeKey<C>, Flight<'d> = F> + 'd,
        A: Slots<F, Index = NativeSlot<C>, Capacity = H> + AsRef<D::Driver<'d>>,
        A::Retirement: reclaim::Queue<Returned = NativeReturned<C>, Class = J>,
        D::Driver<'d>: buffer::Access<native::raw::Root<'d, B>, F::Exhausted, Capacity = N>,
        M: Mode<'d, Q, O>,
    {
        let mut input = MaybeUninit::uninit();
        let packet = Self::next(slot::raw::Vacant::new(&mut input), loan.backend)?;
        take.commit();
        let Some(mut packet) = packet else {
            return Some(Ok(None));
        };
        let packet = packet.get_mut();
        let result = packet.route::<Q, O, M, D, A, R>(loan, status, observer, output);
        if result.is_err() {
            packet.release(loan.backend, loan.fds.as_ref());
        }
        Some(result)
    }

    fn route<'event, Q, O, M, D, A, R>(
        &mut self,
        loan: &mut super::Loan<'_, 'd, C, D, A, R>,
        status: &mut ControlFlow<()>,
        observer: &O,
        output: slot::raw::Vacant<'event, event::raw::Completion<'d, F>>,
    ) -> Result<Option<event::raw::Delivery<'event, 'd, F>>, F::Fault>
    where
        D: host::raw::Drain<Key = NativeKey<C>, Flight<'d> = F> + 'd,
        A: Slots<F, Index = NativeSlot<C>, Capacity = H> + AsRef<D::Driver<'d>>,
        A::Retirement: reclaim::Queue<Returned = NativeReturned<C>, Class = J>,
        D::Driver<'d>: buffer::Access<native::raw::Root<'d, B>, F::Exhausted, Capacity = N>,
        M: Mode<'d, Q, O>,
    {
        let fds = &loan.fds;
        self.admit(fds)?;
        match self.parts.raw.token.decode() {
            token::Decoded::Flight(key) => {
                // SAFETY: this native CQ and the descriptor view belong to the same flight arena.
                let Some(flight) = (unsafe { loan.flights.bind(key, fds.as_ref()) }) else {
                    return Err(self.parts.unbound());
                };
                let (kind, route) = flight.routing();
                let event = self.resolve(flight, kind, fds, output)?;
                // SAFETY: this event consumed the same bound flight as the route.
                return Ok(Some(unsafe { event::raw::Delivery::new(route, event) }));
            }
            token::Decoded::Framework(control) => match self.parts.frame(control) {
                frame::Control::Shutdown => {
                    if let Err(cause) = self.parts.raw.outcome.shutdown() {
                        return Err(self.parts.reject(
                            fault::Subject::Control(control.control()),
                            fault::Violation::Outcome(cause),
                        ));
                    }
                    *loan.source = None;
                    *status = M::observed(observer);
                }
                frame::Control::Tuning(tune) => {
                    if let Some(state) =
                        self.parts
                            .advance(&mut loan.backend.tuning, tune, control.control())?
                    {
                        return Ok(Some(self.tuning(
                            state,
                            loan.flights,
                            fds,
                            control.control(),
                            output,
                        )?));
                    }
                }
                frame::Control::ClosePrep | frame::Control::Unknown => {
                    return Err(self.parts.control(control));
                }
            },
            token::Decoded::Close(returned) => self.parts.returned(returned, fds)?,
            token::Decoded::CancelFlight(key) => self
                .parts
                .cancel(&mut loan.backend.tuning, host::Cancel::Flight(key))?,
            token::Decoded::CancelTuning(tune) => self
                .parts
                .cancel(&mut loan.backend.tuning, host::Cancel::Tuning(tune))?,
            token::Decoded::Invalid => return Err(self.parts.unbound()),
        }
        Ok(None)
    }

    fn resolve<'event, A, R>(
        &mut self,
        flight: F,
        observed: kind::Native,
        fds: &A,
        output: slot::raw::Vacant<'event, event::raw::Completion<'d, F>>,
    ) -> Result<slot::Occupied<'event, event::raw::Completion<'d, F>>, F::Fault>
    where
        A: Slots<F, Index = NativeSlot<C>, Capacity = H> + AsRef<R>,
        R: buffer::Access<native::raw::Root<'d, B>, F::Exhausted, Capacity = N>,
    {
        let event = match observed.into() {
            kind::Shape::Socket(proof) => {
                if let Err(cause) = self.parts.plain() {
                    return Err(self.parts.reject_bound(flight, cause));
                }
                let creation = match fds.creation(flight.target(proof)) {
                    Some(creation) => creation,
                    None => return Err(self.parts.reject_bound(flight, fault::Violation::Slot)),
                };
                let outcome = match self.parts.raw.outcome.unit() {
                    Ok(outcome) => outcome,
                    Err(cause) => {
                        return Err(self
                            .parts
                            .reject_bound(flight, fault::Violation::Outcome(cause)));
                    }
                };
                let entry = Entry::new(flight, proof, Flow::Last);
                let value = match outcome {
                    Ok(()) => fds.created(creation),
                    Err(errno) => {
                        fds.fail_create(creation);
                        Err(F::SocketFailure::from(socket::Create::socket(errno)))
                    }
                };
                Kind::Socket(entry.with_value(value)).into()
            }
            kind::Shape::Open(proof) => {
                // SAFETY: this flight owns the open result through delivery.
                let value = match unsafe { owned::decode::<false, _, _, _, _, _, _>(&self.parts) } {
                    Ok(value) => value,
                    Err(cause) => return Err(self.parts.reject_bound(flight, cause)),
                };
                Kind::Open(Entry::new(flight, proof, Flow::Last).with_value(value)).into()
            }
            kind::Shape::AcceptFd(proof) => {
                // SAFETY: this accept flight uniquely owns the native result.
                let value = match unsafe { owned::decode::<true, _, _, _, _, _, _>(&self.parts) } {
                    Ok(value) => value,
                    Err(cause) => return Err(self.parts.reject_bound(flight, cause)),
                };
                let flow = self.parts.flow();
                Kind::AcceptFd(Entry::new(flight, proof, flow).with_value(Item::new(flow, value)))
                    .into()
            }
            kind::Shape::Accept(proof) => {
                let value = match self.accepting(fds) {
                    Ok(value) => value,
                    Err(cause) => return Err(self.parts.reject_bound(flight, cause)),
                };
                event::raw::Completion::accepted(
                    flight,
                    proof,
                    self.parts.flow(),
                    value.map_err(F::AcceptFailure::from),
                    fds,
                )
            }
            kind::Shape::Recv(proof) => {
                let flow = self.parts.flow();
                let outcome = match self.parts.raw.outcome.decode() {
                    Decode::Value(value) if value.get() != 0 => {
                        let len = F::Length::from(value);
                        let driver = fds.as_ref();
                        let Some(buffer) = self.buffer.take() else {
                            let owners = driver.owners();
                            let cause = if owners.is_full() {
                                fault::Violation::Provided(provided::raw::Full {
                                    capacity: owners.capacity(),
                                })
                            } else {
                                fault::Violation::Buffer
                            };
                            return Err(self.parts.reject_bound(flight, cause));
                        };
                        let bid = self.parts.raw.flags.bid().0;
                        // SAFETY: this packet retains the original BID, selected owner and initialized prefix.
                        return match unsafe {
                            event::raw::Completion::received(
                                flight, proof, flow, len, buffer, bid, output,
                            )
                        } {
                            Ok(output) => Ok(output),
                            Err((flight, buffer, _)) => {
                                self.buffer = Some(buffer);
                                Err(self.parts.reject_bound(
                                    flight,
                                    fault::Violation::BufferLength {
                                        actual: len,
                                        capacity: driver.buffer_len(),
                                    },
                                ))
                            }
                        };
                    }
                    Decode::Value(_) if self.buffer.is_none() => Ok(()),
                    Decode::Value(value) => {
                        return Err(self.parts.reject_bound(
                            flight,
                            fault::Violation::Outcome(crate::error::Returned::value(value)),
                        ));
                    }
                    Decode::Error(errno) => {
                        if self.buffer.is_some() {
                            return Err(self.parts.reject_bound(flight, fault::Violation::Buffer));
                        }
                        Err(errno)
                    }
                    Decode::Invalid(invalid) => {
                        return Err(self.parts.reject_bound(
                            flight,
                            fault::Violation::Outcome(crate::error::Returned::invalid(invalid)),
                        ));
                    }
                };
                event::raw::Completion::control(flight, proof, flow, outcome, fds.as_ref())
            }
            kind::Shape::Send(proof) => Kind::Send(self.bytes(flight, proof)?).into(),
            kind::Shape::SendOwned(proof) => {
                let value = match self.parts.bytes() {
                    Ok(value) => value,
                    Err(cause) => return Err(self.parts.reject_bound(flight, cause)),
                };
                Kind::SendOwned(flight.owned(proof, value)).into()
            }
            kind::Shape::Write(proof) => Kind::Write(self.bytes(flight, proof)?).into(),
            kind::Shape::Read(proof) => Kind::Read(self.bytes(flight, proof)?).into(),
            kind::Shape::Connect(proof) => {
                let value = match self.parts.unit() {
                    Ok(value) => value,
                    Err(cause) => return Err(self.parts.reject_bound(flight, cause)),
                };
                Kind::Connect(
                    Entry::new(flight, proof, Flow::Last)
                        .with_value(value.map_err(Connect::Connect)),
                )
                .into()
            }
            kind::Shape::Poll(proof) => {
                let value = match self.parts.poll() {
                    Ok(value) => value,
                    Err(cause) => return Err(self.parts.reject_bound(flight, cause)),
                };
                Kind::Poll(Entry::new(flight, proof, Flow::Last).with_value(value)).into()
            }
            kind::Shape::Sync(proof) => {
                let value = match self.parts.unit() {
                    Ok(value) => value,
                    Err(cause) => return Err(self.parts.reject_bound(flight, cause)),
                };
                Kind::Sync(Entry::new(flight, proof, Flow::Last).with_value(value)).into()
            }
            kind::Shape::Tuning(proof) => {
                let value = match self.parts.unit() {
                    Ok(Ok(())) => Ok(0),
                    Ok(Err(error)) => Err(error),
                    Err(cause) => return Err(self.parts.reject_bound(flight, cause)),
                };
                Kind::Tuning(Entry::new(flight, proof, Flow::Last).with_value(value)).into()
            }
        };
        Ok(output.insert(event))
    }

    fn bytes<K: kind::Flight>(
        &self,
        flight: F,
        proof: kind::Witness<K>,
    ) -> Result<ByteEntry<F, K>, F::Fault> {
        let value = match self.parts.bytes() {
            Ok(value) => value,
            Err(cause) => return Err(self.parts.reject_bound(flight, cause)),
        };
        Ok(Entry::new(flight, proof, Flow::Last).with_value(value))
    }

    pub(super) fn accepting<A>(&self, fds: &A) -> Decoded<A::Accepted, C, F, S, N, H, J>
    where
        A: Slots<F, Index = NativeSlot<C>, Capacity = H>,
    {
        if self.buffer.is_some() {
            return Err(fault::Violation::Buffer);
        }
        let outcome = match self.parts.raw.outcome.decode() {
            Decode::Value(value) => {
                let index =
                    NativeSlot::<C>::try_from(value.get()).map_err(fault::Violation::SlotIndex)?;
                Ok(A::Accepted::try_from((index, fds.accept_cap()))
                    .map_err(fault::Violation::Descriptor)?)
            }
            Decode::Error(errno) => Err(errno),
            Decode::Invalid(invalid) => {
                return Err(fault::Violation::Outcome(crate::error::Returned::invalid(
                    invalid,
                )));
            }
        };
        Ok(outcome)
    }

    fn tuning<'event, D, A>(
        &self,
        state: crate::driver::raw::Occupied<'_, NativeKey<C>, OPTIONS>,
        flights: &'d D,
        fds: &A,
        control: NativeControl<C>,
        output: slot::raw::Vacant<'event, event::raw::Completion<'d, F>>,
    ) -> Result<event::raw::Delivery<'event, 'd, F>, F::Fault>
    where
        D: host::raw::Drain<Key = NativeKey<C>, Flight<'d> = F> + 'd,
        A: AsRef<D::Driver<'d>>,
    {
        let outcome = self.parts.tuning_value(&state, control)?;
        let target = state.target();
        // SAFETY: the paired native tuning terminal retains this target until settlement.
        let Some(flight) = (unsafe { flights.bind(target, fds.as_ref()) }) else {
            state.clear();
            let echo = fault::Echo::new(target);
            return Err(self.parts.reject(
                fault::Subject::Tuning { echo, control },
                fault::Violation::Stale(echo),
            ));
        };
        let (observed, route) = flight.routing();
        let event = match observed.into() {
            kind::Shape::Connect(proof) => {
                let value = connected(state, outcome);
                Kind::Connect(Entry::new(flight, proof, Flow::Last).with_value(value)).into()
            }
            kind::Shape::Tuning(proof) => {
                state.clear();
                Kind::Tuning(Entry::new(flight, proof, Flow::Last).with_value(outcome)).into()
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
        // SAFETY: both successful tuning arms settle the flight that supplied the route.
        Ok(unsafe { event::raw::Delivery::new(route, output.insert(event)) })
    }

    pub(super) fn ended<V>(
        &self,
        flight: F,
        value: Result<V, Violation<C, F, S, N, H, J>>,
    ) -> Result<(fault::Echo<NativeKey<C>>, V), F::Fault> {
        match value {
            Ok(value) => Ok((fault::Echo::new(flight.end(Flow::Last)), value)),
            Err(cause) => Err(self.parts.reject_bound(flight, cause)),
        }
    }

    pub(super) fn release<R>(&mut self, backend: &mut Engine<C>, driver: &R)
    where
        R: buffer::Access<native::raw::Root<'d, B>, F::Exhausted>,
    {
        if self.buffer.take().is_some() {
            // SAFETY: taking the pending owner returns the BID selected from these unchanged flags.
            unsafe { memory::raw::Release::release(backend, self.parts.raw.flags.bid().0) };
            driver.release();
        }
    }
}

pub(super) fn connected<E>(
    state: impl Occupied<E>,
    outcome: Result<u32, Errno>,
) -> Result<(), Connect> {
    let failed = state.is_failed();
    state.clear();
    match outcome {
        Err(errno) if failed => Err(Connect::Option(errno)),
        Err(errno) => Err(Connect::Connect(errno)),
        Ok(_) => Ok(()),
    }
}
