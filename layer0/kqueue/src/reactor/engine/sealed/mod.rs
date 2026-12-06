use crate::{
    Backend,
    reactor::{
        Engine, Key, NativeFault, NativeReport, Owned, Slot, Slots,
        engine::{Fault, Token},
        entry::event::{Event, Keyed, Native},
    },
    sockets::Handle,
};
use dope_sys::{
    Buffer as _, Errno,
    engine::{self, register},
    io::{
        fd::Fd as _,
        reactor::{
            complete::{self, Capture as _, flags::Flow},
            event::{self, Entry, Item, Kind, fault, kind},
            read,
            ready::{
                self,
                delivery::entry,
                store::{self, State as _},
            },
            retry,
        },
        socket::{Create, Prepare as _},
    },
    memory::buffer::Access,
    table::{self, Files as _, change, reclaim::Queue as _, token::host},
};
use o3::{
    buffer::{self, bytes::bounded, storage::provided},
    mem::slot,
};

use std::os::fd::OwnedFd;

mod poll;
mod socket;
pub(super) use poll::Poll;

pub(super) struct Delivery<'a, 'd, C: ready::Driver, D, A, R> {
    pub(super) engine: &'a mut Engine<C>,
    flights: &'d D,
    pub(super) files: A,
    pub(super) report: &'a mut R,
    pub(super) source: &'a mut Option<register::Source<'d>>,
    pub(super) deferred: &'a mut bool,
}

impl<'a, 'd, C, D, A, R> Delivery<'a, 'd, C, D, A, R>
where
    C: ready::Driver,
    D: host::raw::Drain + 'd,
{
    pub(super) fn borrow<O>(owner: &'a mut O) -> Self
    where
        O: engine::raw::Owner<'d, Engine<C>, D, A, Report = R>,
    {
        // SAFETY: this loan keeps the engine with its own tables until application re-entry.
        let (engine, flights, files, report, source, deferred) = unsafe { owner.parts() };
        Self {
            engine,
            flights,
            files,
            report,
            source,
            deferred,
        }
    }

    pub(super) fn flight(&self, key: D::Key) -> Option<D::Flight<'d>>
    where
        A: AsRef<D::Driver<'d>>,
    {
        // SAFETY: only entries dequeued from this same native owner are resolved here.
        unsafe { self.flights.bind(key, self.files.as_ref()) }
    }
}

impl<
    'd,
    C,
    D,
    A,
    R,
    E,
    F,
    G,
    Control,
    Selection,
    Limit,
    Returned,
    Overflow,
    Class,
    PollCause,
    CancelFailure,
    Missing,
    Creation,
> Delivery<'_, 'd, C, D, A, R>
where
    C: ready::Driver,
    C::Context: store::Exec<Event = Event<E, Token<C>>> + 'd,
    <C::Context as store::Context>::Files: table::Files<Slots<C>, Handle = Handle>,
    E: entry::Context<Outbound = A::Outbound, Handle = Handle, Failure = F::AcceptFailure>,
    E::Outbound: Into<Owned<C>>,
    E::Reader: read::Context<Slots = Slots<C>, Key = Key<C>, Flow = Flow>,
    E::Writer: retry::Context<Outcome = Result<F::Length, Errno>, Unit = Result<(), Errno>>,
    D: host::raw::Drain<Key = Key<C>, Flight<'d> = F, Driver<'d> = G> + 'd,
    F: host::Flight<
            Key = Key<C>,
            Fault = NativeFault<C, F, A, Control, Selection, Limit, Returned, Overflow, Class>,
            Reported = NativeReport<C, F, A, PollCause, CancelFailure, Missing, Creation>,
        >,
    F::Observation: for<'s> From<&'s C::Observation>,
    C::Observation: complete::Capture<fault::Echo<Key<C>>, A::Physical, Flow>,
    A: table::Slots<
            F,
            Index = <Slots<C> as change::raw::Slots>::Index,
            Capacity = <Slots<C> as change::raw::Slots>::Capacity,
            Physical = Slot<C>,
            Accepted = <Slots<C> as table::raw::Slots>::Accepted,
        > + AsRef<G>,
    Token<C>: 'd,
    Creation: From<Create>,
    F::SocketFailure: From<Create>,
    R: event::Report<Event = F::Reported>,
    Engine<C>: table::Retire<'d, A::Retirement>,
    F::Reported:
        From<<<Engine<C> as table::Retire<'d, A::Retirement>>::Output as IntoIterator>::Item>,
{
    pub(super) fn retire(&mut self) {
        let view = self.files.retirement();
        table::Retire::drain(self.engine, view, view.pending(), self.report);
    }

    fn release<B>(&mut self, buffer: Token<C>)
    where
        G: Access<provided::raw::Root<'d, Token<C>, B, ()>, F::Exhausted>,
        B: buffer::raw::Fixed<Token<C>> + 'd,
    {
        drop(buffer);
        self.files.as_ref().release();
    }

    fn wrong_kind(
        key: Key<C>,
        flight: F,
        expected: kind::Native,
        observed: kind::Native,
    ) -> Fault<F> {
        fault::Fault {
            observation: (&C::Observation::operation(fault::Echo::new(key))).into(),
            subject: fault::Subject::Target(flight.reject(Flow::Last)),
            violation: fault::Violation::Operation { expected, observed },
        }
    }

    fn wrong_slot(
        key: Key<C>,
        queued: A::Physical,
        resolved: Option<A::Physical>,
        target: F::Target<kind::Socket>,
    ) -> Fault<F> {
        fault::Fault {
            observation: (&C::Observation::creation(fault::Echo::new(key), queued, resolved))
                .into(),
            subject: fault::Subject::Target(target.into()),
            violation: fault::Violation::Slot,
        }
    }

    pub(super) fn resolve<'event, B>(
        &mut self,
        keyed: Keyed<E, Token<C>>,
        flight: F,
        output: slot::raw::Vacant<'event, event::raw::Completion<'d, F>>,
    ) -> Result<slot::Occupied<'event, event::raw::Completion<'d, F>>, Fault<F>>
    where
        G: Access<provided::raw::Root<'d, Token<C>, B, ()>, F::Exhausted>,
        B: buffer::raw::Fixed<Token<C>> + 'd,
    {
        let Keyed { ud: key, state } = keyed;
        let observed = flight.kind();
        let state = match (state, kind::Shape::from(observed)) {
            (Native::AcceptSuccess { accepted, flow }, kind::Shape::Accept(proof)) => {
                return Ok(output.insert(event::raw::Completion::accepted(
                    flight,
                    proof,
                    flow,
                    Ok(accepted),
                    &self.files,
                )));
            }
            (Native::AcceptFailure { failure, flow }, kind::Shape::Accept(proof)) => {
                return Ok(output.insert(event::raw::Completion::accepted(
                    flight,
                    proof,
                    flow,
                    Err(failure),
                    &self.files,
                )));
            }
            (Native::RecvData { flow, buffer }, kind::Shape::Recv(proof)) => {
                let vacant = match self.files.as_ref().owners().try_vacant() {
                    Ok(vacant) => vacant,
                    Err(full) => {
                        let len = buffer.len();
                        let cause = fault::Fault {
                            observation: (&C::Observation::receive(
                                fault::Echo::new(key),
                                len,
                                flow,
                            ))
                                .into(),
                            subject: fault::Subject::Target(flight.reject(Flow::Last)),
                            violation: fault::Violation::Provided(full),
                        };
                        self.release::<B>(buffer);
                        return Err(cause);
                    }
                };
                let entry = Entry::new(flight, proof, flow);
                // SAFETY: this completion and fixed vacancy retain the same original context.
                let buffer = unsafe { buffer::raw::Fixed::insert(vacant, buffer) };
                // SAFETY: native completion admitted the unchanged ABI-bounded prefix.
                let buffer = unsafe { bounded::raw::Input::new(buffer) };
                let value = bounded::Value::from_raw(buffer);
                return Ok(
                    output.insert(Kind::RecvData(entry.with_value(Item::new(flow, value))).into())
                );
            }
            (Native::RecvControl { result, flow }, kind::Shape::Recv(proof)) => {
                return Ok(output.insert(event::raw::Completion::control(
                    flight,
                    proof,
                    flow,
                    result,
                    self.files.as_ref(),
                )));
            }
            (Native::Send { result }, kind::Shape::Send(proof)) => {
                let entry = Entry::new(flight, proof, Flow::Last);
                return Ok(output.insert(Kind::Send(entry.with_value(result)).into()));
            }
            (Native::Send { result }, kind::Shape::SendOwned(proof)) => {
                return Ok(output.insert(Kind::SendOwned(flight.owned(proof, result)).into()));
            }
            (Native::Connect { result }, kind::Shape::Connect(proof)) => {
                let entry = Entry::new(flight, proof, Flow::Last);
                return Ok(output.insert(
                    Kind::Connect(entry.with_value(result.map_err(event::Connect::Connect))).into(),
                ));
            }
            (Native::Create { slot, result }, kind::Shape::Socket(proof)) => {
                let entry = Entry::new(flight, proof, Flow::Last);
                let queued: A::Physical = Into::<A::Physical>::into(slot);
                let creation = match self.files.creation(entry.token()) {
                    Some(creation) if Into::<A::Physical>::into(*creation.as_ref()) == queued => {
                        creation
                    }
                    creation => {
                        let resolved: Option<A::Physical> = creation
                            .as_ref()
                            .map(|creation| Into::<A::Physical>::into(*creation.as_ref()));
                        if let Some(creation) = creation {
                            self.files.fail_create(creation);
                        }
                        let failure = Self::wrong_slot(key, queued, resolved, entry.token());
                        self.dispose::<true, B>(key, Native::Create { slot, result });
                        return Err(failure);
                    }
                };
                let handle = match result {
                    Ok(handle) => handle,
                    Err(error) => {
                        self.files.fail_create(creation);
                        return Ok(
                            output.insert(Kind::Socket(entry.with_value(Err(error.into()))).into())
                        );
                    }
                };
                if let Err(cause) = self
                    .engine
                    .state
                    .edit()
                    .files
                    .install(Into::<Owned<C>>::into(slot), handle)
                {
                    self.files.fail_create(creation);
                    self.record(event::Reclaimed::Socket {
                        echo: fault::Echo::new(key),
                        slot: queued,
                        result: Ok(()),
                        close: None,
                    });
                    return Err(fault::Fault {
                        observation: (&C::Observation::creation(
                            fault::Echo::new(key),
                            queued,
                            Some(queued),
                        ))
                            .into(),
                        subject: fault::Subject::Target(entry.token().into()),
                        violation: fault::Violation::Install(cause),
                    });
                }
                return Ok(output
                    .insert(Kind::Socket(entry.with_value(self.files.created(creation))).into()));
            }
            (Native::Open { result }, kind::Shape::Open(proof)) => {
                let entry = Entry::new(flight, proof, Flow::Last);
                return Ok(output.insert(Kind::Open(entry.with_value(result)).into()));
            }
            (Native::Write { result }, kind::Shape::Write(proof)) => {
                let entry = Entry::new(flight, proof, Flow::Last);
                return Ok(output.insert(Kind::Write(entry.with_value(result)).into()));
            }
            (Native::Read { result }, kind::Shape::Read(proof)) => {
                let entry = Entry::new(flight, proof, Flow::Last);
                return Ok(output.insert(Kind::Read(entry.with_value(result)).into()));
            }
            (Native::Sync { result }, kind::Shape::Sync(proof)) => {
                let entry = Entry::new(flight, proof, Flow::Last);
                return Ok(output.insert(Kind::Sync(entry.with_value(result)).into()));
            }
            (state, _) => state,
        };
        let expected = match &state {
            Native::AcceptSuccess { .. } | Native::AcceptFailure { .. } => kind::Native::Accept,
            Native::RecvData { .. } | Native::RecvControl { .. } => kind::Native::Recv,
            Native::Send { .. } => kind::Native::Send,
            Native::Connect { .. } => kind::Native::Connect,
            Native::Create { .. } => kind::Native::Socket,
            Native::Open { .. } => kind::Native::Open,
            Native::Write { .. } => kind::Native::Write,
            Native::Read { .. } => kind::Native::Read,
            Native::Sync { .. } => kind::Native::Sync,
        };
        let failure = Self::wrong_kind(key, flight, expected, observed);
        self.dispose::<true, B>(key, state);
        Err(failure)
    }

    fn record(&mut self, event: F::Reported) {
        self.retire();
        self.report.report(event);
    }

    pub(super) fn dispose<const REJECTED: bool, B>(
        &mut self,
        key: Key<C>,
        state: Native<E, Token<C>>,
    ) where
        G: Access<provided::raw::Root<'d, Token<C>, B, ()>, F::Exhausted>,
        B: buffer::raw::Fixed<Token<C>> + 'd,
    {
        let echo = fault::Echo::new(key);
        let event = match state {
            Native::AcceptSuccess { accepted, flow } => event::Reclaimed::Accept {
                echo,
                result: Ok(self.files.abandon(accepted)),
                flow,
            },
            Native::AcceptFailure { failure, flow } => event::Reclaimed::Accept {
                echo,
                result: Err(failure),
                flow,
            },
            Native::RecvData { flow, buffer } => {
                let event = event::Reclaimed::Recv {
                    echo,
                    result: Ok(buffer.len()),
                    flow,
                };
                if REJECTED {
                    self.record(event);
                    self.release::<B>(buffer);
                } else {
                    self.release::<B>(buffer);
                    self.record(event);
                }
                return;
            }
            Native::RecvControl { result, flow } => event::Reclaimed::Recv {
                echo,
                result: result.map(|()| 0),
                flow,
            },
            Native::Send { result } => event::Reclaimed::Send { echo, result },
            Native::Connect { result } => event::Reclaimed::Connect {
                echo,
                result: result.map_err(event::Connect::Connect),
            },
            Native::Create { slot, result } => {
                let (result, close) =
                    Self::closed(result.map(Backend::into_fd).map_err(Into::into));
                event::Reclaimed::Socket {
                    echo,
                    slot: Into::<A::Physical>::into(slot),
                    result,
                    close,
                }
            }
            Native::Open { result } => {
                let (result, close) = Self::closed(result);
                event::Reclaimed::Open {
                    echo,
                    result,
                    close,
                }
            }
            Native::Write { result } => event::Reclaimed::Write { echo, result },
            Native::Read { result } => event::Reclaimed::Read { echo, result },
            Native::Sync { result } => event::Reclaimed::Sync { echo, result },
        };
        self.record(event);
    }

    pub(super) fn reclaim<const RESUME: bool, B>(
        &mut self,
        done: Event<E, Token<C>>,
    ) -> Result<(), Fault<F>>
    where
        G: Access<provided::raw::Root<'d, Token<C>, B, ()>, F::Exhausted>,
        B: buffer::raw::Fixed<Token<C>> + 'd,
    {
        let Some(Keyed { ud: key, state }) = done.0 else {
            self.retire();
            let owned = self.source.take().is_some();
            if RESUME && owned {
                *self.deferred = true;
            } else {
                self.report.report(event::Reclaimed::Shutdown);
            }
            return Ok(());
        };
        let mut result = Ok(());
        if let Some(flight) = self.flight(key) {
            match &state {
                Native::AcceptSuccess { flow, .. }
                | Native::AcceptFailure { flow, .. }
                | Native::RecvData { flow, .. }
                | Native::RecvControl { flow, .. } => {
                    flight.end(*flow);
                }
                Native::Create { slot, .. } => {
                    let observed = flight.kind();
                    match kind::Shape::from(observed) {
                        kind::Shape::Socket(proof) => {
                            let target = flight.target(proof);
                            let creation = self.files.creation(target);
                            flight.finish();
                            let queued = Into::<A::Physical>::into(*slot);
                            let resolved = creation
                                .as_ref()
                                .map(|creation| Into::<A::Physical>::into(*creation.as_ref()));
                            if resolved != Some(queued) {
                                result = Err(Self::wrong_slot(key, queued, resolved, target));
                            }
                            if let Some(creation) = creation {
                                self.files.fail_create(creation);
                            }
                        }
                        _ => {
                            result = Err(Self::wrong_kind(
                                key,
                                flight,
                                kind::Native::Socket,
                                observed,
                            ))
                        }
                    }
                }
                Native::Send { .. }
                | Native::Connect { .. }
                | Native::Open { .. }
                | Native::Write { .. }
                | Native::Read { .. }
                | Native::Sync { .. } => flight.finish(),
            }
        }
        self.dispose::<false, B>(key, state);
        result
    }

    fn closed<Error>(
        opened: Result<OwnedFd, Error>,
    ) -> (Result<(), Error>, Option<Result<(), Errno>>) {
        match opened {
            Ok(fd) => (Ok(()), Some(Backend::close::<Errno>(fd))),
            Err(error) => (Err(error), None),
        }
    }
}
