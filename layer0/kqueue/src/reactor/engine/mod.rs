use crate::{
    Backend, Unsupported,
    output::state,
    reactor::{
        Closed, Context, Guard, Key, NativeFault, NativeReport, Owned, Queue, Slot, Slots, State,
        entry::event::Event, input::sealed::registry::Reads, watch,
    },
    sockets::Handle,
    store::{buffer::ReceivePool, table::Files},
};
use dope_sys::{
    Errno,
    engine::{self, Drain, Failure, Mode, admit, register, shutdown},
    io::{
        reactor::{
            Full,
            complete::{self, Queue as _},
            event::{self, Report as _, fault},
            ready::{
                self, Poll as _,
                store::{self, config},
            },
            retry::{self, State as _},
        },
        request,
        socket::Create,
    },
    memory::buffer::Access,
    table::{
        self, Files as _, change,
        closed::{Completed, File},
        reclaim::{self, Item as _, View},
        token::host,
    },
};
use o3::{
    buffer::storage::provided::native,
    mem::{self, slot},
};
use std::{convert::Infallible, mem::MaybeUninit, ops::ControlFlow, task};
mod backend;
mod sealed;

type Fault<F> = <F as host::Flight>::Fault;
type Dispatch<H, E, F> = Result<(ControlFlow<H, Drain>, ControlFlow<()>), Failure<E, Fault<F>>>;

pub struct Engine<C: ready::Driver> {
    pub(in crate::reactor) state: State<C>,
    pub(in crate::reactor) pending: Queue<C>,
}

impl<C: ready::Driver> Engine<C> {
    pub(crate) fn try_new(
        config: config::Build<C>,
    ) -> Result<(Self, Context<C::Receive>), store::Create> {
        let (recv, context) =
            ReceivePool::try_new(config.receive).map_err(store::Create::Allocation)?;
        let reads = Reads::try_new(config.plan).map_err(store::Create::Allocation)?;
        let retries = state::State::try_new(config.plan).map_err(store::Create::Allocation)?;
        let pending = Queue::<C>::try_new(config.capacity).map_err(store::Create::Queue)?;
        let files = Files::try_new(config.slots).map_err(store::Create::Allocation)?;
        let poll = watch::Poll::try_new().map_err(store::Create::Reactor)?;
        Ok((
            Self {
                state: State {
                    retries,
                    files,
                    poll,
                    reads,
                    recv,
                },
                pending,
            },
            context,
        ))
    }

    /// Current local accepted-slot availability; this does not reserve the slot.
    pub fn can_accept(&self) -> bool {
        self.state.files.can_accept()
    }
}

impl<C: ready::Driver> engine::Buffer for Engine<C> {
    type Layout = C::Receive;
    type Token = Unsupported;
    type Context = Context<C::Receive>;
    type Retained = ();
    type Arena<T> = native::raw::Arena<T>;
    type Root<'d, T>
        = native::raw::Root<'d, T>
    where
        T: 'd,
        Self::Retained: 'd;
}

impl<C: ready::Driver> engine::Install<Owned<C>, Handle> for Engine<C> {
    type Error = table::Install<<Slots<C> as change::raw::Slots>::Index>;

    fn install(&mut self, slot: Owned<C>, handle: Handle) -> Result<(), Self::Error> {
        self.state.files.install(slot, handle)
    }
}

impl<C: ready::Driver, S> engine::Cancel<S, <Backend as admit::Native>::Permit> for Engine<C> {
    fn cancel(&mut self, permit: &<Backend as admit::Native>::Permit, _: S) -> Result<(), Full> {
        match *permit {}
    }
}

impl<'d, C, V> table::Retire<'d, V> for Engine<C>
where
    C: ready::Driver,
    V: View<Slot = Slot<C>>,
{
    type Output = Option<Closed<C>>;

    fn retire<'a>(
        &'a mut self,
        pending: reclaim::Kind<V::Close, V::Retire>,
        view: V,
    ) -> task::Poll<Self::Output>
    where
        'd: 'a,
    {
        let slot = match &pending {
            reclaim::Kind::Close(item) => item.slot(),
            reclaim::Kind::Retire(item) => item.slot(),
        };
        let done = self.state.close(slot, &mut self.pending);
        view.commit(pending);
        task::Poll::Ready(match done {
            Completed {
                file: File::Closed(Ok(())),
                reactor: Ok(()),
                ..
            } => None,
            failed => Some(failed),
        })
    }
}

impl<C> admit::Admit<C> for Engine<C>
where
    C: ready::Driver<Handle = Handle> + admit::Context<Native = Backend, Key = Key<C>>,
    C::Inputs: request::Context<Target = Slot<C>, Outbound = C::Outbound>,
{
    type Admission<'a>
        = Guard<'a, State<C>, <Queue<C> as complete::Queue>::Vacancy<'a>>
    where
        Self: 'a;

    fn try_admit(&mut self) -> Result<Self::Admission<'_>, Full> {
        if self.state.poll.is_failed() {
            return Err(Full);
        }
        let Some(vacant) = self.pending.vacant() else {
            return Err(Full);
        };
        Ok(Guard::new(&mut self.state, vacant))
    }
}

impl<C: ready::Driver> shutdown::Shutdown for Engine<C> {
    type State = Infallible;

    /// The unallocated projection and engine's receive pool form one native owner.
    /// Synchronous syscalls retain no borrowed pointer after they return.
    fn try_shutdown(self, _: Self::Context) -> Result<(), Self::State> {
        Ok(())
    }
}

impl<C: ready::Driver> complete::Observe for Engine<C> {
    type Observation = C::Observation;
}

impl<C: ready::Driver> engine::raw::Register for Engine<C> {
    unsafe fn register(&mut self, source: register::Source<'_>) -> Result<(), register::Error> {
        self.state
            .poll
            .arm_shutdown(source.fd, C::shutdown(source.interest))
            .map_err(register::Error::Register)
    }
}

impl<C> Engine<C>
where
    C: ready::Driver<Handle = Handle>,
{
    pub fn dispatch<
        'd,
        'p,
        Q,
        O,
        M,
        D,
        F,
        A,
        G,
        B,
        Tag,
        Control,
        Selection,
        Limit,
        Overflow,
        PollCause,
        CancelFailure,
        Missing,
        Creation,
    >(
        mode: &mut M,
        quota: &mem::raw::Shared<'_, Tag>,
        work: M::Work,
        pending: &mut M::Pending<'p>,
        observer: &O,
    ) -> Dispatch<M::Held, C::PollFailure, F>
    where
        C: ready::raw::Decode,
        State<C>: 'd,
        C: ready::Driver<Outbound = A::Outbound, Failure = F::AcceptFailure>,
        A::Outbound: Into<Owned<C>>,
        C::Writer: retry::Context<Outcome = Result<F::Length, Errno>, Unit = Result<(), Errno>>,
        F: host::Flight<
                Key = Key<C>,
                Fault = NativeFault<C, F, A, Control, Selection, Limit, Overflow>,
                Reported = NativeReport<C, F, A, PollCause, CancelFailure, Missing, Creation>,
            >,
        F::Observation: for<'a> From<&'a C::Observation>,
        A: table::Slots<
                F,
                Index = <Slots<C> as change::raw::Slots>::Index,
                Capacity = <Slots<C> as change::raw::Slots>::Capacity,
                Physical = Slot<C>,
                Accepted = <Slots<C> as table::raw::Slots>::Accepted,
            > + AsRef<G>,
        G: Access<native::raw::Root<'d, B>, F::Exhausted, Capacity = Limit>,
        B: native::raw::Context + 'd,
        Selection: From<native::raw::Index>,
        Creation: From<Create>,
        F::SocketFailure: From<Create>,
        F::Reported: From<Closed<C>>,
        D: host::raw::Drain<Key = Key<C>, Flight<'d> = F, Driver<'d> = G, Reported = F::Reported>
            + 'd,
        'd: 'p,
        M: Mode<'d, Q, O, Flight = F> + engine::raw::Owner<'d, Self, D, A>,
    {
        let cursor = {
            let backend = sealed::Delivery::borrow(mode).engine;
            backend.state.poll.check().map_err(Failure::Native)?;
            if quota.remaining() == 0 {
                0
            } else {
                backend.state.poll.next_lane()
            }
        };
        let mut status = ControlFlow::Continue(());
        let mut schedule = sealed::Poll::new(cursor);
        let result = 'turn: loop {
            let before = quota.remaining();
            if before == 0 {
                break Ok(());
            }
            let mut step = 0usize;
            while schedule
                .completions(&mut sealed::Delivery::borrow(mode), quota, &mut step)
                .map_err(Failure::Native)?
            {
                let start = quota.remaining();
                {
                    let mut budget = quota.lease_up_to::<event::raw::Completion<'d, F>>(start);
                    {
                        let deferred = sealed::Delivery::borrow(mode).deferred;
                        if *deferred && let Some(take) = budget.take() {
                            take.commit();
                            *deferred = false;
                            status = M::observed(observer);
                        }
                    }
                    'drain: while let Some(take) = budget.take() {
                        let mut storage = MaybeUninit::uninit();
                        let event = {
                            let mut delivery = sealed::Delivery::borrow(mode);
                            let Some(entry) = delivery.engine.pending.pop_front() else {
                                break;
                            };
                            take.commit();
                            let keyed = match entry {
                                complete::Dequeued::Reclaim(done) => {
                                    if let Err(fault) = delivery.reclaim::<false, true, B>(done) {
                                        break 'turn Err(fault);
                                    }
                                    continue 'drain;
                                }
                                complete::Dequeued::Emit(Event(Some(keyed))) => keyed,
                                complete::Dequeued::Emit(Event(None)) => {
                                    *delivery.source = None;
                                    status = M::observed(observer);
                                    continue 'drain;
                                }
                            };
                            let Some(flight) = delivery.flight(keyed.ud) else {
                                delivery.dispose::<false, true, B>(keyed.ud, keyed.state);
                                continue 'drain;
                            };
                            let output = slot::Vacant::new(&mut storage);
                            match delivery.resolve::<B>(keyed, flight, output) {
                                Ok(event) => event,
                                Err(fault) => break 'turn Err(fault),
                            }
                        };
                        if let ControlFlow::Break(value) = M::emit(mode, event, work, pending) {
                            return Ok((ControlFlow::Break(value), status));
                        }
                    }
                }
            }
            if quota.remaining() == before {
                break Ok(());
            }
        };
        let backend = sealed::Delivery::borrow(mode).engine;
        let more = !backend.pending.is_empty()
            || backend.state.can_resume()
            || backend.state.has_changes();
        let drain = if more { Drain::Pending } else { Drain::Drained };
        match result {
            Ok(()) => Ok((ControlFlow::Continue(drain), status)),
            Err(fault) => Err(Failure::Completion(fault::Dispatch::new(drain, fault))),
        }
    }

    pub fn finish<
        'd,
        const STOP: bool,
        const RESUME: bool,
        D,
        F,
        A,
        B,
        Control,
        Selection,
        Limit,
        Overflow,
        PollCause,
        CancelFailure,
        Missing,
        Creation,
    >(
        owner: &mut impl engine::raw::Owner<'d, Self, D, A>,
        _: shutdown::Mode<STOP, RESUME>,
    ) -> Result<(), shutdown::Cause<Fault<F>, PollCause>>
    where
        State<C>: 'd,
        C: ready::Driver<Outbound = A::Outbound, Failure = F::AcceptFailure>,
        A::Outbound: Into<Owned<C>>,
        C::Writer: retry::Context<Outcome = Result<F::Length, Errno>, Unit = Result<(), Errno>>,
        F: host::Flight<
                Key = Key<C>,
                Fault = NativeFault<C, F, A, Control, Selection, Limit, Overflow>,
                Reported = NativeReport<C, F, A, PollCause, CancelFailure, Missing, Creation>,
            >,
        F::Observation: for<'a> From<&'a C::Observation>,
        F::Fault: Copy,
        A: table::Slots<
                F,
                Index = <Slots<C> as change::raw::Slots>::Index,
                Capacity = <Slots<C> as change::raw::Slots>::Capacity,
                Physical = Slot<C>,
                Accepted = <Slots<C> as table::raw::Slots>::Accepted,
            > + AsRef<D::Driver<'d>>,
        D::Driver<'d>: Access<native::raw::Root<'d, B>, F::Exhausted, Capacity = Limit>,
        B: native::raw::Context + 'd,
        Selection: From<native::raw::Index>,
        Creation: From<Create>,
        F::SocketFailure: From<Create>,
        F::Reported: From<Closed<C>>,
        D: host::raw::Drain<Key = Key<C>, Flight<'d> = F, Reported = F::Reported> + 'd,
        PollCause: From<C::PollFailure>,
    {
        let mut delivery = sealed::Delivery::borrow(owner);
        let reactor = match delivery.engine.state.quiesce::<RESUME>() {
            Ok(()) => None,
            Err(ready::Failures { first, rest }) => {
                delivery
                    .report
                    .report(event::Reclaimed::Reactor(first.into()));
                for cause in rest.into_iter().flatten() {
                    delivery
                        .report
                        .report(event::Reclaimed::Reactor(cause.into()));
                }
                Some(first)
            }
        };
        let mut done = None;
        loop {
            let value = match delivery.engine.pending.pop_front() {
                Some(complete::Dequeued::Emit(value) | complete::Dequeued::Reclaim(value)) => value,
                None if STOP && !RESUME && reactor.is_none() => {
                    let Some(value) = delivery.engine.state.cancel() else {
                        break;
                    };
                    value
                }
                None => break,
            };
            if let Err(cause) = delivery.reclaim::<RESUME, RESUME, B>(value) {
                done.get_or_insert(cause);
                delivery.report.report(event::Reclaimed::Fault(cause));
            }
        }
        match (reactor, done) {
            (None, None) => {
                delivery.retire();
                Ok(())
            }
            (None, Some(cause)) => Err(shutdown::Cause::Completion(cause)),
            (Some(cause), done) => Err(shutdown::Cause::Reactor {
                cause: cause.into(),
                completion: done,
            }),
        }
    }
}

impl<C: ready::raw::Decode> Engine<C> {
    pub fn commit<'a, 'd, O, D, A, Tag>(
        owner: &'a mut O,
        quota: mem::raw::Shared<'_, Tag>,
        retry: bool,
    ) -> Result<bool, C::PollFailure>
    where
        State<C>: 'a,
        O: engine::raw::Owner<'d, Self, D, A>,
        D: host::raw::Drain + 'd,
        A: AsRef<D::Driver<'d>>,
        D::Driver<'d>: engine::Pending,
    {
        use engine::Pending as _;
        let mut loan = sealed::Delivery::borrow(owner);
        let changes = sealed::Poll::flush(&mut loan, &quota)?;
        drop(quota);
        let pending = retry || loan.files.as_ref().has_deferred();
        Ok(changes || pending)
    }
}
