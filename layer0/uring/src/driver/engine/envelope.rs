use std::{marker::PhantomData, num, task::Poll};

use dope_sys::{
    Errno,
    engine::{register, ring},
    io::{
        fd::Fd,
        file,
        reactor::{
            complete::{
                self, Decode, Entry as _, Flags as _, Outcome as _, Record as _,
                flags::{Flow, Meta as _},
            },
            event::{self, Connect, Entry, Kind, fault, kind},
        },
        socket::{
            self,
            option::tuning::{Missing, Occupied as _, Table as _},
        },
    },
    kernel::Returned as _,
    memory::{
        self,
        buffer::{self, Access as _},
    },
    ring::ready::{Complete as _, Ready as _},
    table::{
        Slots,
        reclaim::{self, Queue as _},
        token::{
            self, Codec as _, Tuning as _,
            frame::{self, Decode as _},
            host::{self, Echo as _},
        },
    },
};
use o3::{
    buffer::storage::provided::{self, native},
    mem::slot,
};

use crate::{
    Backend,
    driver::engine::Engine,
    driver::tuning::{Occupied, Progress as _, Table},
    reactor::cq,
};

use crate::driver::engine::{
    Frame, NativeControl, NativeFault, NativeKey, NativeReport, NativeReturned, NativeSlot,
    Subject, Tune, Violation,
};

pub(super) struct Envelope<'d, C: ring::Context, B, F: host::Flight> {
    pub(super) parts: Parts<C, F>,
    pub(super) buffer: Option<native::raw::Pending<'d, B>>,
}

#[repr(C)]
pub(super) struct Parts<C: ring::Context, F: host::Flight> {
    pub(super) token: C::Token,
    pub(super) outcome: cq::Outcome,
    pub(super) flags: cq::Flags,
    flight: PhantomData<fn() -> F>,
}

impl<C, F, S, N, H, J> Parts<C, F>
where
    C: ring::Context,
    NativeSlot<C>: TryFrom<u32>,
    F: host::Flight<Key = NativeKey<C>, Fault = NativeFault<C, F, S, N, H, J>>,
    F::Observation: for<'a> From<&'a crate::Observed<C::Token>>,
{
    pub(super) fn reject(
        &self,
        subject: Subject<C, F>,
        cause: Violation<C, F, S, N, H, J>,
    ) -> F::Fault {
        let observed = crate::Observed::new(self.token, self.outcome, self.flags);
        fault::Fault {
            observation: (&observed).into(),
            subject,
            violation: cause,
        }
    }

    pub(super) fn flow(&self) -> Flow {
        self.flags.meta().flow()
    }

    fn is_plain(&self) -> bool {
        self.flags.0 == 0
    }

    pub(super) fn unbound(&self) -> F::Fault {
        self.reject(fault::Subject::Unbound, fault::Violation::UserData)
    }

    pub(super) fn frame(&self, control: Frame<C>) -> frame::Control<Tune<C>> {
        if self.is_plain() {
            control.decode()
        } else {
            frame::Control::Unknown
        }
    }

    pub(super) fn control(&self, frame: Frame<C>) -> F::Fault {
        self.reject(
            fault::Subject::Control(frame.control()),
            fault::Violation::Control,
        )
    }

    fn bytes(&self) -> Result<Result<F::Length, Errno>, Violation<C, F, S, N, H, J>> {
        self.plain()?;
        Ok(self
            .outcome
            .bytes()
            .map_err(fault::Violation::Outcome)?
            .map(F::Length::from))
    }

    fn unit(&self) -> Result<Result<(), Errno>, Violation<C, F, S, N, H, J>> {
        self.plain()?;
        self.outcome.unit().map_err(fault::Violation::Outcome)
    }

    fn plain(&self) -> Result<(), Violation<C, F, S, N, H, J>> {
        if !self.is_plain() {
            return Err(fault::Violation::Result);
        }
        Ok(())
    }

    fn tuning_value<const OPTIONS: usize>(
        &self,
        state: &Occupied<'_, NativeKey<C>, OPTIONS>,
        control: NativeControl<C>,
    ) -> Result<Result<u32, Errno>, F::Fault> {
        let (expected, value) = state.output();
        let cause = match self.outcome.bytes() {
            Ok(Ok(actual)) if actual.get() as usize == expected => return Ok(Ok(value)),
            Ok(Ok(actual)) => crate::error::Returned::value(actual),
            Ok(Err(error)) => return Ok(Err(error)),
            Err(error) => error,
        };
        Err(self.reject(
            fault::Subject::Control(control),
            fault::Violation::Outcome(cause),
        ))
    }
}

impl<'d, C, B, F, S, N, H, J, const OPTIONS: usize> Envelope<'d, C, B, F>
where
    C: ring::Context<Tuning = Table<NativeKey<C>, OPTIONS>>,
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
        let (ring, tuning) = ring::Backend::split(backend);
        let parts = match tuning.next(ring.submission()) {
            Some(Some(tune)) => Parts {
                token: C::Token::tuning(tune),
                outcome: cq::Outcome::from_error(Errno::CANCELED),
                flags: cq::Flags::new(0),
                flight: PhantomData,
            },
            Some(None) => return Some(None),
            None => {
                let complete::Parts {
                    token,
                    outcome,
                    flags,
                } = ring.pop()?.into_parts();
                Parts {
                    token,
                    outcome,
                    flags,
                    flight: PhantomData,
                }
            }
        };
        Some(Some(output.insert(Self {
            parts,
            buffer: None,
        })))
    }

    pub(super) fn admit<A, R>(&mut self, fds: &A) -> Result<(), F::Fault>
    where
        A: Slots<F, Index = NativeSlot<C>, Capacity = H> + AsRef<R>,
        A::Retirement: reclaim::Queue<Returned = NativeReturned<C>, Class = J>,
        R: buffer::Access<native::raw::Root<'d, B>, F::Exhausted, Capacity = N>,
    {
        if let Some(bid) = self.parts.flags.meta().buffer() {
            // SAFETY: the original queue uniquely transfers this BID from its paired mapping.
            self.buffer = Some(match unsafe { fds.as_ref().owners().select(bid.0) } {
                Ok(buffer) => buffer,
                Err(error) => {
                    return Err(self.reject_raw(fds, fault::Raw::BufferIndex(error.into())));
                }
            });
        }
        if !self.parts.flags.is_valid() {
            return Err(self.reject_raw(fds, fault::Raw::Flags));
        }
        Ok(())
    }

    pub(super) fn resolve<'event, A, R>(
        &mut self,
        flight: F,
        fds: &A,
        output: slot::raw::Vacant<'event, event::raw::Completion<'d, F>>,
    ) -> Result<slot::Occupied<'event, event::raw::Completion<'d, F>>, F::Fault>
    where
        A: Slots<F, Index = NativeSlot<C>, Capacity = H> + AsRef<R>,
        R: buffer::Access<native::raw::Root<'d, B>, F::Exhausted, Capacity = N>,
    {
        let event = match flight.kind().into() {
            kind::Shape::Socket(proof) => {
                if let Err(cause) = self.parts.plain() {
                    return Err(self.reject_bound(flight, cause));
                }
                let creation = match fds.creation(flight.target(proof)) {
                    Some(creation) => creation,
                    None => return Err(self.reject_bound(flight, fault::Violation::Slot)),
                };
                let outcome = match self.parts.outcome.unit() {
                    Ok(outcome) => outcome,
                    Err(cause) => {
                        return Err(self.reject_bound(flight, fault::Violation::Outcome(cause)));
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
                if let Err(cause) = self.parts.plain() {
                    return Err(self.reject_bound(flight, cause));
                }
                // SAFETY: this original selected flight uniquely owns the native open result.
                let value =
                    match unsafe { <Backend as file::raw::Completion>::open(self.parts.outcome) } {
                        Ok(value) => value,
                        Err(cause) => {
                            return Err(self.reject_bound(
                                flight,
                                fault::Violation::Outcome(crate::error::Returned::invalid(cause)),
                            ));
                        }
                    };
                Kind::Open(Entry::new(flight, proof, Flow::Last).with_value(value)).into()
            }
            kind::Shape::Accept(proof) => {
                let value = match self.accepting(fds) {
                    Ok(value) => value,
                    Err(cause) => return Err(self.reject_bound(flight, cause)),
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
                let outcome = match self.parts.outcome.decode() {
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
                            return Err(self.reject_bound(flight, cause));
                        };
                        let bid = (self.parts.flags.0 >> 16) as u16;
                        // SAFETY: this packet retains the original BID, selected owner and initialized prefix.
                        return match unsafe {
                            event::raw::Completion::received(
                                flight, proof, flow, len, buffer, bid, output,
                            )
                        } {
                            Ok(output) => Ok(output),
                            Err((flight, buffer, _)) => {
                                self.buffer = Some(buffer);
                                Err(self.reject_bound(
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
                        return Err(self.reject_bound(
                            flight,
                            fault::Violation::Outcome(crate::error::Returned::value(value)),
                        ));
                    }
                    Decode::Error(errno) => {
                        if self.buffer.is_some() {
                            return Err(self.reject_bound(flight, fault::Violation::Buffer));
                        }
                        Err(errno)
                    }
                    Decode::Invalid(invalid) => {
                        return Err(self.reject_bound(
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
                    Err(cause) => return Err(self.reject_bound(flight, cause)),
                };
                Kind::SendOwned(flight.owned(proof, value)).into()
            }
            kind::Shape::Write(proof) => Kind::Write(self.bytes(flight, proof)?).into(),
            kind::Shape::Read(proof) => Kind::Read(self.bytes(flight, proof)?).into(),
            kind::Shape::Connect(proof) => {
                let value = match self.parts.unit() {
                    Ok(value) => value,
                    Err(cause) => return Err(self.reject_bound(flight, cause)),
                };
                Kind::Connect(
                    Entry::new(flight, proof, Flow::Last)
                        .with_value(value.map_err(Connect::Connect)),
                )
                .into()
            }
            kind::Shape::Sync(proof) => {
                let value = match self.parts.unit() {
                    Ok(value) => value,
                    Err(cause) => return Err(self.reject_bound(flight, cause)),
                };
                Kind::Sync(Entry::new(flight, proof, Flow::Last).with_value(value)).into()
            }
            kind::Shape::Tuning(proof) => {
                let value = match self.parts.unit() {
                    Ok(Ok(())) => Ok(0),
                    Ok(Err(error)) => Err(error),
                    Err(cause) => return Err(self.reject_bound(flight, cause)),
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
    ) -> Result<Entry<F, K, Result<F::Length, Errno>>, F::Fault> {
        let value = match self.parts.bytes() {
            Ok(value) => value,
            Err(cause) => return Err(self.reject_bound(flight, cause)),
        };
        Ok(Entry::new(flight, proof, Flow::Last).with_value(value))
    }

    fn accepting<A>(
        &self,
        fds: &A,
    ) -> Result<Result<A::Accepted, Errno>, Violation<C, F, S, N, H, J>>
    where
        A: Slots<F, Index = NativeSlot<C>, Capacity = H>,
    {
        if self.buffer.is_some() {
            return Err(fault::Violation::Buffer);
        }
        let outcome = match self.parts.outcome.decode() {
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

    pub(super) fn tuning<'event, D, A>(
        &self,
        state: Occupied<'_, NativeKey<C>, OPTIONS>,
        flights: &'d D,
        fds: &A,
        control: NativeControl<C>,
        output: slot::raw::Vacant<'event, event::raw::Completion<'d, F>>,
    ) -> Result<slot::Occupied<'event, event::raw::Completion<'d, F>>, F::Fault>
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
        let observed = flight.kind();
        let event = match observed.into() {
            kind::Shape::Connect(proof) => {
                let failed = state.option_failed();
                state.clear();
                let value = match outcome {
                    Ok(_) => Ok(()),
                    Err(error) => Err(classify(error, failed)),
                };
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
        Ok(output.insert(event))
    }

    fn retire(&self, echo: impl host::Echo) -> Poll<()> {
        if self.parts.is_plain() && self.parts.outcome.is_zero() {
            echo.complete();
            Poll::Ready(())
        } else {
            echo.retry();
            Poll::Pending
        }
    }

    fn reject_raw<A>(&self, fds: &A, cause: fault::Raw<S>) -> F::Fault
    where
        A: Slots<F>,
        A::Retirement: reclaim::Queue<Returned = NativeReturned<C>, Class = J>,
    {
        let closed = match self.parts.token.closed() {
            Some(returned) => fds.retirement().bind(returned),
            None => host::Closed::Missing,
        };
        match closed {
            host::Closed::Ready(echo) => match self.retire(echo) {
                Poll::Ready(()) | Poll::Pending => self
                    .parts
                    .reject(fault::Subject::Unbound, fault::Violation::Raw(cause)),
            },
            host::Closed::Class {
                echo,
                expected,
                observed,
            } => {
                echo.retry();
                self.parts.reject(
                    fault::Subject::Unbound,
                    fault::Violation::RawClass {
                        cause,
                        expected,
                        observed,
                    },
                )
            }
            host::Closed::Missing => self
                .parts
                .reject(fault::Subject::Unbound, fault::Violation::Raw(cause)),
        }
    }

    pub(super) fn returned<A>(&self, returned: NativeReturned<C>, fds: &A) -> Result<(), F::Fault>
    where
        A: Slots<F>,
        A::Retirement: reclaim::Queue<Returned = NativeReturned<C>, Class = J>,
    {
        match fds.retirement().bind(returned) {
            host::Closed::Ready(echo) => match self.retire(echo) {
                Poll::Ready(()) => Ok(()),
                Poll::Pending => Err(self
                    .parts
                    .reject(fault::Subject::Unbound, fault::Violation::Close)),
            },
            host::Closed::Class {
                echo,
                expected,
                observed,
            } => {
                echo.retry();
                Err(self.parts.reject(
                    fault::Subject::Unbound,
                    fault::Violation::Class { expected, observed },
                ))
            }
            host::Closed::Missing => Err(self.parts.unbound()),
        }
    }

    pub(super) fn cancel(
        &self,
        state: &mut C::Tuning,
        cancel: host::Cancel<NativeKey<C>, Tune<C>>,
    ) -> Result<(), F::Fault> {
        let subject = match &cancel {
            host::Cancel::Flight(echo) => fault::Subject::CancelFlight(fault::Echo::new(*echo)),
            host::Cancel::Tuning(tune) => fault::Subject::CancelTuning(tune.slot()),
        };
        if !self.parts.is_plain() {
            return Err(self.parts.reject(subject, fault::Violation::Control));
        }
        let outcome = self.parts.outcome;
        if outcome.is_error()
            && let host::Cancel::Tuning(tune) = &cancel
        {
            let slot: num::NonZero<u32> = tune.slot().into();
            state.retry_cancel(slot.get() - 1);
        }
        match outcome.canceled() {
            Ok(()) => Ok(()),
            Err(cause) => Err(self.parts.reject(subject, fault::Violation::Outcome(cause))),
        }
    }

    pub(super) fn reject_bound(&self, flight: F, cause: Violation<C, F, S, N, H, J>) -> F::Fault {
        let target = flight.reject(self.parts.flow());
        self.parts.reject(fault::Subject::Target(target), cause)
    }
}

impl<'d, C, B, F, S, N, H, J, P, K, M, T, V, X, const OPTIONS: usize> Envelope<'d, C, B, F>
where
    C: ring::Context<Tuning = Table<NativeKey<C>, OPTIONS>>,
    B: native::raw::Context + 'd,
    NativeSlot<C>: TryFrom<u32>,
    F: host::Flight<
            Key = NativeKey<C>,
            Fault = NativeFault<C, F, S, N, H, J>,
            Reported = NativeReport<F, P, K, M, T, V, X>,
        >,
    F::Observation: for<'a> From<&'a crate::Observed<C::Token>>,
    F::AcceptFailure: From<Errno>,
    F::SocketFailure: From<socket::Create>,
    S: From<native::raw::Index>,
    X: From<socket::Create>,
{
    pub(super) fn reclaim<const RESUME: bool, D, A, R>(
        &mut self,
        backend: &mut Engine<C>,
        flights: &'d D,
        fds: &A,
        report: &mut R,
        source: &mut Option<register::Source<'d>>,
        pending: &mut bool,
    ) -> Result<(), F::Fault>
    where
        D: host::raw::Drain<Key = NativeKey<C>, Flight<'d> = F> + 'd,
        A: Slots<F, Index = NativeSlot<C>, Capacity = H, Physical = T, Reclaimed = V>
            + AsRef<D::Driver<'d>>,
        A::Retirement: reclaim::Queue<Returned = NativeReturned<C>, Class = J>,
        D::Driver<'d>: buffer::Access<native::raw::Root<'d, B>, F::Exhausted, Capacity = N>,
        R: event::Report<Event = F::Reported>,
    {
        let result = match self.admit(fds) {
            Ok(()) => {
                self.complete::<RESUME, _, _, _>(backend, flights, fds, report, source, pending)
            }
            Err(cause) => Err(cause),
        };
        match result {
            Ok(()) => Ok(()),
            Err(cause) => {
                if let Some(buffer) = self.buffer.take() {
                    // SAFETY: the original paired engine reclaims this affine selected buffer.
                    unsafe { memory::raw::Release::release(backend, buffer) };
                    fds.as_ref().release();
                }
                Err(cause)
            }
        }
    }

    fn complete<const RESUME: bool, D, A, R>(
        &mut self,
        backend: &mut Engine<C>,
        flights: &'d D,
        fds: &A,
        report: &mut R,
        source: &mut Option<register::Source<'d>>,
        pending: &mut bool,
    ) -> Result<(), F::Fault>
    where
        D: host::raw::Drain<Key = NativeKey<C>, Flight<'d> = F> + 'd,
        A: Slots<F, Index = NativeSlot<C>, Capacity = H, Physical = T, Reclaimed = V>
            + AsRef<D::Driver<'d>>,
        A::Retirement: reclaim::Queue<Returned = NativeReturned<C>, Class = J>,
        D::Driver<'d>: buffer::Access<native::raw::Root<'d, B>, F::Exhausted, Capacity = N>,
        R: event::Report<Event = F::Reported>,
    {
        let flight = match self.parts.token.decode() {
            token::Decoded::Flight(key) => {
                // SAFETY: the paired CQ supplied this result; reclamation preserves its flow.
                let Some(flight) = (unsafe { flights.bind(key, fds.as_ref()) }) else {
                    return Err(self.parts.unbound());
                };
                flight
            }
            token::Decoded::Framework(control) => {
                match self.parts.frame(control) {
                    frame::Control::Tuning(tune) => {
                        let control = control.control();
                        let index: num::NonZero<u32> = tune.slot().into();
                        let state = match backend
                            .tuning
                            .complete(index.get() - 1, &mut self.parts.outcome)
                        {
                            Ok(Some(state)) => state,
                            Ok(None) => return Ok(()),
                            Err(missing) => {
                                let cause = match missing {
                                    Missing::Slot => fault::Violation::Slot,
                                    Missing::Vacant => fault::Violation::Control,
                                };
                                return Err(self
                                    .parts
                                    .reject(fault::Subject::Control(control), cause));
                            }
                        };
                        let result = self.parts.tuning_value(&state, control)?;
                        let target = state.target();
                        // SAFETY: this paired tuning terminal retains its original target.
                        let Some(flight) = (unsafe { flights.bind(target, fds.as_ref()) }) else {
                            state.clear();
                            let echo = fault::Echo::new(target);
                            return Err(self.parts.reject(
                                fault::Subject::Tuning { echo, control },
                                fault::Violation::Stale(echo),
                            ));
                        };
                        let observed = flight.kind();
                        let event = match observed.into() {
                            kind::Shape::Connect(_) => {
                                let failed = state.option_failed();
                                state.clear();
                                event::Reclaimed::Connect {
                                    echo: fault::Echo::new(flight.end(Flow::Last)),
                                    result: match result {
                                        Ok(_) => Ok(()),
                                        Err(error) => Err(classify(error, failed)),
                                    },
                                }
                            }
                            kind::Shape::Tuning(_) => {
                                state.clear();
                                event::Reclaimed::Tuning {
                                    echo: fault::Echo::new(flight.end(Flow::Last)),
                                    result: match result {
                                        Ok(_) => Ok(()),
                                        Err(error) => Err(error),
                                    },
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
                        report.report(event);
                        return Ok(());
                    }
                    frame::Control::Shutdown => {
                        let outcome = self.parts.outcome;
                        if let Err(cause) = outcome.stopped() {
                            return Err(self.parts.reject(
                                fault::Subject::Control(control.control()),
                                fault::Violation::Outcome(cause),
                            ));
                        }
                        if source.is_some() && outcome.is_error() {
                            return Ok(());
                        }
                        let owned = source.take().is_some();
                        if RESUME && owned {
                            *pending = true;
                        } else {
                            report.report(event::Reclaimed::Shutdown);
                        }
                    }
                    frame::Control::ClosePrep => {
                        return match self.parts.outcome.aborted() {
                            Ok(()) => Ok(()),
                            Err(cause) => Err(self.parts.reject(
                                fault::Subject::Control(control.control()),
                                fault::Violation::Outcome(cause),
                            )),
                        };
                    }
                    frame::Control::Unknown => return Err(self.parts.control(control)),
                }
                return Ok(());
            }
            token::Decoded::Close(returned) => return self.returned(returned, fds),
            token::Decoded::CancelFlight(key) => {
                return self.cancel(&mut backend.tuning, host::Cancel::Flight(key));
            }
            token::Decoded::CancelTuning(tune) => {
                return self.cancel(&mut backend.tuning, host::Cancel::Tuning(tune));
            }
            token::Decoded::Invalid => return Err(self.parts.unbound()),
        };
        let event = match flight.kind().into() {
            kind::Shape::Socket(proof) => {
                let outcome = match self.parts.unit() {
                    Ok(outcome) => outcome,
                    Err(cause) => return Err(self.reject_bound(flight, cause)),
                };
                let creation = match fds.creation(flight.target(proof)) {
                    Some(creation) => creation,
                    None => return Err(self.reject_bound(flight, fault::Violation::Slot)),
                };
                let echo = fault::Echo::new(flight.end(Flow::Last));
                let slot = *creation.as_ref();
                let result = match outcome {
                    Ok(()) => {
                        fds.reclaim(creation);
                        Ok(())
                    }
                    Err(errno) => {
                        fds.fail_create(creation);
                        Err(X::from(socket::Create::socket(errno)))
                    }
                };
                report.report(event::Reclaimed::Socket {
                    echo,
                    slot: slot.into(),
                    result,
                    close: None,
                });
                return Ok(());
            }
            kind::Shape::Open(proof) => {
                if let Err(cause) = self.parts.plain() {
                    return Err(self.reject_bound(flight, cause));
                }
                // SAFETY: this original flight owns the native descriptor; decode and close happen once.
                let opened =
                    match unsafe { <Backend as file::raw::Completion>::open(self.parts.outcome) } {
                        Ok(opened) => opened,
                        Err(cause) => {
                            return Err(self.reject_bound(
                                flight,
                                fault::Violation::Outcome(crate::error::Returned::invalid(cause)),
                            ));
                        }
                    };
                let subject = fault::Subject::Target(flight.target(proof).into());
                let echo = fault::Echo::new(flight.end(Flow::Last));
                let (result, close) = match opened {
                    Ok(file) => (Ok(()), Some(<Backend as Fd>::close::<Errno>(file))),
                    Err(errno) => (Err(errno), None),
                };
                let event = event::Reclaimed::Open {
                    echo,
                    result,
                    close,
                };
                if let Some(Err(errno)) = close {
                    let cause = self.parts.reject(subject, fault::Violation::Cleanup(errno));
                    report.report(event);
                    return Err(cause);
                }
                report.report(event);
                return Ok(());
            }
            kind::Shape::Accept(_) => {
                let outcome = match self.accepting(fds) {
                    Ok(outcome) => outcome,
                    Err(cause) => return Err(self.reject_bound(flight, cause)),
                };
                let flow = self.parts.flow();
                let echo = fault::Echo::new(flight.end(flow));
                let result = match outcome {
                    Ok(accepted) => Ok(fds.abandon(accepted)),
                    Err(error) => Err(F::AcceptFailure::from(error)),
                };
                report.report(event::Reclaimed::Accept { echo, result, flow });
                return Ok(());
            }
            kind::Shape::Recv(_) => {
                let empty = self.buffer.is_none();
                let outcome = match self.parts.outcome.decode() {
                    Decode::Value(value) => {
                        if (value.get() == 0) != empty {
                            return Err(self.reject_bound(flight, fault::Violation::Buffer));
                        }
                        Ok(value)
                    }
                    Decode::Error(errno) => {
                        if !empty {
                            return Err(self.reject_bound(flight, fault::Violation::Buffer));
                        }
                        Err(errno)
                    }
                    Decode::Invalid(invalid) => {
                        return Err(self.reject_bound(
                            flight,
                            fault::Violation::Outcome(crate::error::Returned::invalid(invalid)),
                        ));
                    }
                };
                let flow = self.parts.flow();
                let echo = fault::Echo::new(flight.end(flow));
                let result = outcome.map(|value| value.get() as usize);
                if let Some(buffer) = self.buffer.take() {
                    // SAFETY: this original paired engine reclaims the consumed pending owner.
                    unsafe { memory::raw::Release::release(backend, buffer) };
                    fds.as_ref().release();
                }
                report.report(event::Reclaimed::Recv { echo, result, flow });
                return Ok(());
            }
            kind::Shape::Send(_) | kind::Shape::SendOwned(_) => {
                let result = match self.parts.bytes() {
                    Ok(result) => result,
                    Err(cause) => return Err(self.reject_bound(flight, cause)),
                };
                event::Reclaimed::Send {
                    echo: fault::Echo::new(flight.end(Flow::Last)),
                    result,
                }
            }
            kind::Shape::Write(_) => {
                let result = match self.parts.bytes() {
                    Ok(result) => result,
                    Err(cause) => return Err(self.reject_bound(flight, cause)),
                };
                event::Reclaimed::Write {
                    echo: fault::Echo::new(flight.end(Flow::Last)),
                    result,
                }
            }
            kind::Shape::Read(_) => {
                let result = match self.parts.bytes() {
                    Ok(result) => result,
                    Err(cause) => return Err(self.reject_bound(flight, cause)),
                };
                event::Reclaimed::Read {
                    echo: fault::Echo::new(flight.end(Flow::Last)),
                    result,
                }
            }
            kind::Shape::Connect(_) => {
                let result = match self.parts.unit() {
                    Ok(result) => result,
                    Err(cause) => return Err(self.reject_bound(flight, cause)),
                };
                event::Reclaimed::Connect {
                    echo: fault::Echo::new(flight.end(Flow::Last)),
                    result: result.map_err(Connect::Connect),
                }
            }
            kind::Shape::Sync(_) => {
                let result = match self.parts.unit() {
                    Ok(result) => result,
                    Err(cause) => return Err(self.reject_bound(flight, cause)),
                };
                event::Reclaimed::Sync {
                    echo: fault::Echo::new(flight.end(Flow::Last)),
                    result,
                }
            }
            kind::Shape::Tuning(_) => {
                let result = match self.parts.unit() {
                    Ok(result) => result,
                    Err(cause) => return Err(self.reject_bound(flight, cause)),
                };
                event::Reclaimed::Tuning {
                    echo: fault::Echo::new(flight.end(Flow::Last)),
                    result,
                }
            }
        };
        report.report(event);
        Ok(())
    }
}

fn classify(errno: Errno, failed: bool) -> Connect {
    if failed {
        Connect::Option(errno)
    } else {
        Connect::Connect(errno)
    }
}
