use crate::{
    Backend,
    reactor::{
        Closed, Engine, Key, NativeFault, NativeReport, Owned, Slot, Slots,
        engine::Fault,
        entry::event::{Event, Keyed, Native},
    },
    sockets::Handle,
    store::buffer::Buffer,
};
use dope_sys::{
    Errno,
    engine::{self, register},
    io::{
        fd::Fd as _,
        reactor::{
            complete::{Capture as _, flags::Flow},
            event::{self, Entry, Kind, fault, kind},
            ready, retry,
        },
        socket::{Create, Prepare as _},
    },
    memory::buffer::Access,
    table::{self, Files as _, change, reclaim::Queue as _, token::host},
};
use o3::{buffer::storage::provided::native, mem::slot};

use std::os::fd::OwnedFd;

mod poll;
mod release;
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
    F,
    G,
    Control,
    Selection,
    Limit,
    Overflow,
    PollCause,
    CancelFailure,
    Missing,
    Creation,
> Delivery<'_, 'd, C, D, A, R>
where
    C: ready::Driver<Outbound = A::Outbound, Handle = Handle, Failure = F::AcceptFailure>,
    A::Outbound: Into<Owned<C>>,
    C::Writer: retry::Context<Outcome = Result<F::Length, Errno>, Unit = Result<(), Errno>>,
    D: host::raw::Drain<Key = Key<C>, Flight<'d> = F, Driver<'d> = G> + 'd,
    F: host::Flight<
            Key = Key<C>,
            Fault = NativeFault<C, F, A, Control, Selection, Limit, Overflow>,
            Reported = NativeReport<C, F, A, PollCause, CancelFailure, Missing, Creation>,
        >,
    F::Observation: for<'s> From<&'s C::Observation>,
    A: table::Slots<
            F,
            Index = <Slots<C> as change::raw::Slots>::Index,
            Capacity = <Slots<C> as change::raw::Slots>::Capacity,
            Physical = Slot<C>,
            Accepted = <Slots<C> as table::raw::Slots>::Accepted,
        > + AsRef<G>,
    Creation: From<Create>,
    F::SocketFailure: From<Create>,
    R: event::Report<Event = F::Reported>,
    F::Reported: From<Closed<C>>,
{
    pub(super) fn retire(&mut self) {
        let view = self.files.retirement();
        table::Retire::drain(self.engine, view, view.pending(), self.report);
    }

    fn release<B>(&mut self, buffer: Buffer)
    where
        G: Access<native::raw::Root<'d, B>, F::Exhausted>,
        B: 'd,
    {
        self.engine.state.recv.release(buffer);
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
        keyed: Keyed<C, Buffer>,
        flight: F,
        output: slot::Vacant<'event, event::raw::Completion<'d, F>>,
    ) -> Result<event::raw::Delivery<'event, 'd, F>, Fault<F>>
    where
        G: Access<native::raw::Root<'d, B>, F::Exhausted, Capacity = Limit>,
        B: native::raw::Context + 'd,
        Selection: From<native::raw::Index>,
    {
        let (observed, route) = flight.routing();
        let Keyed { ud: key, state } = keyed;
        let event = 'event: {
            let settled = match (state, kind::Shape::from(observed)) {
                (Native::AcceptSuccess { accepted, flow }, kind::Shape::Accept(proof)) => {
                    event::raw::Completion::accepted(flight, proof, flow, Ok(accepted), &self.files)
                }
                (Native::AcceptFailure { failure, flow }, kind::Shape::Accept(proof)) => {
                    event::raw::Completion::accepted(flight, proof, flow, Err(failure), &self.files)
                }
                (Native::RecvData { flow, buffer }, kind::Shape::Recv(proof)) => {
                    let driver = self.files.as_ref();
                    let bid = buffer.bid();
                    let len = buffer.len();
                    let rejected = |flight: F, cause| -> Fault<F> {
                        fault::Fault {
                            observation: (&C::Observation::receive(
                                fault::Echo::new(key),
                                len.into_usize(),
                                flow,
                            ))
                                .into(),
                            subject: fault::Subject::Target(flight.reject(Flow::Last)),
                            violation: cause,
                        }
                    };
                    let pending = match unsafe { driver.owners().select(bid) } {
                        Ok(pending) => pending,
                        Err(index) => {
                            self.release::<B>(buffer);
                            return Err(rejected(
                                flight,
                                fault::Violation::Raw(fault::Raw::BufferIndex(index.into())),
                            ));
                        }
                    };
                    let actual = F::Length::from(len);
                    match unsafe {
                        event::raw::Completion::received(
                            flight, proof, flow, actual, pending, output,
                        )
                    } {
                        Ok(event) => break 'event event,
                        Err((flight, _, _)) => {
                            let capacity = driver.buffer_len();
                            self.release::<B>(buffer);
                            return Err(rejected(
                                flight,
                                fault::Violation::BufferLength { actual, capacity },
                            ));
                        }
                    }
                }
                (Native::RecvControl { result, flow }, kind::Shape::Recv(proof)) => {
                    event::raw::Completion::control(
                        flight,
                        proof,
                        flow,
                        result,
                        self.files.as_ref(),
                    )
                }
                (Native::Send { result }, kind::Shape::Send(proof)) => {
                    let entry = Entry::new(flight, proof, Flow::Last);
                    Kind::Send(entry.with_value(result)).into()
                }
                (Native::Send { result }, kind::Shape::SendOwned(proof)) => {
                    Kind::SendOwned(flight.owned(proof, result)).into()
                }
                (Native::Connect { result }, kind::Shape::Connect(proof)) => {
                    let entry = Entry::new(flight, proof, Flow::Last);
                    Kind::Connect(entry.with_value(result.map_err(event::Connect::Connect))).into()
                }
                (Native::Create { slot, result }, kind::Shape::Socket(proof)) => {
                    let entry = Entry::new(flight, proof, Flow::Last);
                    let queued: A::Physical = Into::<A::Physical>::into(slot);
                    let creation = match self.files.creation(entry.token()) {
                        Some(creation)
                            if Into::<A::Physical>::into(*creation.as_ref()) == queued =>
                        {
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
                            self.dispose::<true, true, B>(key, Native::Create { slot, result });
                            return Err(failure);
                        }
                    };
                    let value = match result {
                        Ok(handle) => {
                            if let Err(cause) = self
                                .engine
                                .state
                                .files
                                .install(Into::<Owned<C>>::into(slot), handle)
                            {
                                self.files.fail_create(creation);
                                self.record::<true>(event::Reclaimed::Socket {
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
                            self.files.created(creation)
                        }
                        Err(error) => {
                            self.files.fail_create(creation);
                            Err(error.into())
                        }
                    };
                    Kind::Socket(entry.with_value(value)).into()
                }
                (Native::Open { result }, kind::Shape::Open(proof)) => {
                    let entry = Entry::new(flight, proof, Flow::Last);
                    Kind::Open(entry.with_value(result)).into()
                }
                (Native::Write { result }, kind::Shape::Write(proof)) => {
                    let entry = Entry::new(flight, proof, Flow::Last);
                    Kind::Write(entry.with_value(result)).into()
                }
                (Native::Read { result }, kind::Shape::Read(proof)) => {
                    let entry = Entry::new(flight, proof, Flow::Last);
                    Kind::Read(entry.with_value(result)).into()
                }
                (Native::Sync { result }, kind::Shape::Sync(proof)) => {
                    let entry = Entry::new(flight, proof, Flow::Last);
                    Kind::Sync(entry.with_value(result)).into()
                }
                (state, _) => {
                    let expected = match &state {
                        Native::AcceptSuccess { .. } | Native::AcceptFailure { .. } => {
                            kind::Native::Accept
                        }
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
                    self.dispose::<true, true, B>(key, state);
                    return Err(failure);
                }
            };
            output.insert(settled)
        };
        // SAFETY: each successful arm settled the bound flight that supplied the route.
        Ok(unsafe { event::raw::Delivery::new(route, event) })
    }

    fn record<const DRAIN: bool>(&mut self, event: F::Reported) {
        if DRAIN {
            self.retire();
        }
        self.report.report(event);
    }

    pub(super) fn dispose<const REJECTED: bool, const DRAIN: bool, B>(
        &mut self,
        key: Key<C>,
        state: Native<C, Buffer>,
    ) where
        G: Access<native::raw::Root<'d, B>, F::Exhausted>,
        B: 'd,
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
                    result: Ok(buffer.len().into_usize()),
                    flow,
                };
                if REJECTED {
                    self.record::<DRAIN>(event);
                    self.release::<B>(buffer);
                } else {
                    self.release::<B>(buffer);
                    self.record::<DRAIN>(event);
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
                    flow: Flow::Last,
                }
            }
            Native::Write { result } => event::Reclaimed::Write { echo, result },
            Native::Read { result } => event::Reclaimed::Read { echo, result },
            Native::Sync { result } => event::Reclaimed::Sync { echo, result },
        };
        self.record::<DRAIN>(event);
    }

    pub(super) fn reclaim<const RESUME: bool, const DRAIN: bool, B>(
        &mut self,
        done: Event<C, Buffer>,
    ) -> Result<(), Fault<F>>
    where
        G: Access<native::raw::Root<'d, B>, F::Exhausted>,
        B: 'd,
    {
        let Some(Keyed { ud: key, state }) = done.0 else {
            let owned = self.source.take().is_some();
            if RESUME && owned {
                self.retire();
                *self.deferred = true;
            } else {
                self.record::<DRAIN>(event::Reclaimed::Shutdown);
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
                    let observed = flight.routing().0;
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
        self.dispose::<false, DRAIN, B>(key, state);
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
