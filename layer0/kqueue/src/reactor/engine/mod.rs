use crate::{
    Backend,
    reactor::{Guard, Key, NativeFault, NativeReport, Owned, Slot, Slots},
    sockets::Handle,
};
use delivery::Delivery;
use dope_sys::{
    Errno,
    engine::{self, Drain, Failure, Mode, Pending as _, admit, register, shutdown},
    io::{
        Close,
        reactor::{
            Full,
            complete::{self, Queue as _, flags::Flow},
            event::{self, Report as _, fault},
            read,
            ready::{
                self, Backend as _, Poll as _,
                delivery::entry,
                store::{self, State as _, submit},
            },
            retry,
        },
        request,
        socket::Create,
    },
    memory::{
        self,
        buffer::{Access, Pool},
    },
    table::{
        self, Files as _, change,
        reclaim::{self, Item as _, View},
        token::host,
    },
};
use o3::{
    buffer::{self, storage::provided},
    mem::{self, slot},
};
use poll::Poll;
use std::{convert::Infallible, mem::MaybeUninit, ops::ControlFlow, task, time};
mod backend;
mod delivery;
mod poll;
mod socket;

type Token<C> = <Engine<C> as engine::Buffer>::Token;
type Fault<F> = <F as host::Flight>::Fault;
pub struct Engine<C: ready::Driver> {
    pub(in crate::reactor) state: C::State,
    pub(in crate::reactor) pending: C::Queue,
}

impl<C: ready::Driver> Engine<C> {
    /// Current local accepted-slot availability; this does not reserve the slot.
    pub fn can_accept(&self) -> bool {
        self.state.view().files.can_accept()
    }
}

impl<C: ready::Driver> engine::Buffer for Engine<C> {
    type Layout = <<C::Context as store::Context>::Pool as Pool>::Layout;
    type Token = <<C::Context as store::Context>::Pool as Pool>::Buffer;
    type Context = <<C::Context as store::Context>::Pool as Pool>::Context;
    type Retained = Self::Token;
    type Arena<T> = provided::raw::Arena<Self::Retained, T, ()>;
    type Root<'d, T>
        = provided::raw::Root<'d, Self::Retained, T, ()>
    where
        T: 'd,
        Self::Retained: 'd;
}

impl<C: ready::Driver>
    engine::Install<
        Owned<C>,
        <<C::Context as store::Context>::Files as table::Files<Slots<C>>>::Handle,
    > for Engine<C>
{
    type Error = table::Install<<Slots<C> as change::raw::Slots>::Index>;

    fn install(
        &mut self,
        slot: Owned<C>,
        handle: <<C::Context as store::Context>::Files as table::Files<Slots<C>>>::Handle,
    ) -> Result<(), Self::Error> {
        self.state.edit().files.install(slot, handle)
    }
}

impl<C: ready::Driver, S> engine::Cancel<S, <Backend as admit::Native>::Permit> for Engine<C> {
    fn cancel(&mut self, permit: &<Backend as admit::Native>::Permit, _: S) -> Result<(), Full> {
        match *permit {}
    }
}

impl<'d, C, V> table::Retire<'d, V> for Engine<C>
where
    C: ready::Driver<Context: 'd>,
    V: View<Slot = <Self as ready::Backend<C>>::Slot>,
{
    type Output = [<Self as ready::Backend<C>>::Closed; 1];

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
        let done = self.close(slot);
        view.commit(pending);
        task::Poll::Ready([done])
    }
}

impl<C> admit::Admit<C> for Engine<C>
where
    C: submit::Context<Handle = Handle> + admit::Context<Native = Backend, Key = Key<C>>,
    C::Inputs: request::Context<Target = Slot<C>, Outbound = C::Outbound>,
{
    type Admission<'a>
        = Guard<'a, C::State, <C::Queue as complete::Queue>::Vacancy<'a>>
    where
        Self: 'a;

    fn try_admit(&mut self) -> Result<Self::Admission<'_>, Full> {
        if self.state.view().poll.is_failed() {
            return Err(Full);
        }
        let Some(vacant) = self.pending.vacant() else {
            return Err(Full);
        };
        Ok(Guard::new(&mut self.state, vacant))
    }
}

impl<C: ready::Driver> Close for Engine<C> {
    type State = Infallible;

    /// Readiness syscalls finish before returning; kevent retains only integer identities.
    /// Closing the queue and files releases their queued buffers and receive pool.
    fn try_close(self) -> Result<(), Infallible> {
        Ok(())
    }
}

impl<C: ready::Driver> shutdown::Shutdown for Engine<C> {
    type State = Infallible;

    /// The unallocated projection and engine's receive pool form one native owner.
    /// Synchronous syscalls retain no borrowed pointer after they return.
    fn try_shutdown(self, _: Self::Context) -> Result<(), Self::State> {
        self.try_close()
    }
}

impl<C: ready::Driver> complete::Observe for Engine<C> {
    type Observation = C::Observation;
}

impl<C: ready::Driver> engine::raw::Register for Engine<C> {
    unsafe fn register(&mut self, source: register::Source<'_>) -> Result<(), register::Error> {
        self.state
            .view()
            .poll
            .arm_shutdown(source.fd, C::shutdown(source.interest))
            .map_err(register::Error::Register)
    }
}

impl<C: ready::Driver> memory::raw::Release<<Self as engine::Buffer>::Token> for Engine<C> {
    unsafe fn release(&mut self, buffer: <Self as engine::Buffer>::Token) {
        drop(buffer);
    }
}

impl<C, E> Engine<C>
where
    C: ready::Driver,
    C::Context: store::Exec<Event = crate::Event<E, Token<C>>>,
    <C::Context as store::Context>::Files: table::Files<Slots<C>, Handle = Handle>,
    E: entry::Context<Outbound: Into<Owned<C>>>,
    E::Reader: read::Context<Slots = Slots<C>, Key = Key<C>, Flow = Flow>,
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
        Returned,
        Overflow,
        Class,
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
    ) -> Result<
        (ControlFlow<M::Held, Drain>, ControlFlow<()>),
        Failure<<Self as ready::Backend<C>>::Failure, Fault<F>>,
    >
    where
        C::Context: ready::raw::Decode + 'd,
        E: entry::Context<Outbound = A::Outbound, Handle = Handle, Failure = F::AcceptFailure>,
        E::Writer: retry::Context<Outcome = Result<F::Length, Errno>, Unit = Result<(), Errno>>,
        F: host::Flight<
                Key = Key<C>,
                Fault = NativeFault<C, F, A, Control, Selection, Limit, Returned, Overflow, Class>,
                Reported = NativeReport<C, F, A, PollCause, CancelFailure, Missing, Creation>,
            >,
        F::Observation: for<'a> From<&'a C::Observation>,
        C::Observation: complete::Capture<fault::Echo<Key<C>>, A::Physical, Flow>,
        A: table::Slots<
                F,
                Index = <Slots<C> as change::raw::Slots>::Index,
                Capacity = <Slots<C> as change::raw::Slots>::Capacity,
                Physical = Slot<C>,
                Accepted = <Slots<C> as table::raw::Slots>::Accepted,
            > + AsRef<G>,
        G: Access<provided::raw::Root<'d, Token<C>, B, ()>, F::Exhausted>,
        B: buffer::raw::Fixed<Token<C>> + 'd,
        Token<C>: 'd,
        Creation: From<Create>,
        F::SocketFailure: From<Create>,
        Self: table::Retire<'d, A::Retirement>,
        F::Reported:
            From<<<Self as table::Retire<'d, A::Retirement>>::Output as IntoIterator>::Item>,
        D: host::raw::Drain<Key = Key<C>, Flight<'d> = F, Driver<'d> = G, Reported = F::Reported>
            + 'd,
        'd: 'p,
        M: Mode<'d, Q, O, Event = event::raw::Completion<'d, F>>
            + engine::raw::Owner<'d, Self, D, A>,
    {
        let cursor = {
            let (backend, _, _, _, _, _) = unsafe { mode.parts() };
            backend.check().map_err(Failure::Native)?;
            if quota.remaining() == 0 {
                0
            } else {
                backend.cursor()
            }
        };
        let mut status = ControlFlow::Continue(());
        let mut schedule = Poll::new(cursor);
        let result = 'turn: loop {
            let mut before = quota.remaining();
            if before == 0 {
                break Ok(());
            }
            let mut step = 0usize;
            while schedule
                .completions::<Q, O, C, D, A, M, Tag>(mode, quota, &mut step, &mut before)
                .map_err(Failure::Native)?
            {
                let start = quota.remaining();
                {
                    let mut budget =
                        quota.lease_up_to::<event::raw::Completion<'d, F>>(quota.remaining());
                    {
                        let (_, _, _, _, _, deferred) = unsafe { mode.parts() };
                        if *deferred && let Some(take) = budget.take() {
                            take.commit();
                            *deferred = false;
                            status = M::observed(observer);
                        }
                    }
                    'drain: while let Some(take) = budget.take() {
                        let mut storage = MaybeUninit::uninit();
                        let event = {
                            let (backend, flights, files, report, source, deferred) =
                                unsafe { mode.parts() };
                            let Some(entry) = backend.pending.pop_front() else {
                                break;
                            };
                            take.commit();
                            let mut delivery = Delivery {
                                engine: backend,
                                flights,
                                files,
                                report,
                            };
                            let keyed = match entry {
                                complete::Dequeued::Reclaim(done) => {
                                    if let Err(fault) =
                                        delivery.reclaim::<false, B>(done, source, deferred)
                                    {
                                        break 'turn Err(fault);
                                    }
                                    continue 'drain;
                                }
                                complete::Dequeued::Emit(crate::Event(Some(keyed))) => keyed,
                                complete::Dequeued::Emit(crate::Event(None)) => {
                                    *source = None;
                                    status = M::observed(observer);
                                    continue 'drain;
                                }
                            };
                            // SAFETY: this completion retains its original flight and descriptor domain.
                            let Some(flight) =
                                (unsafe { flights.bind(keyed.ud, delivery.files.as_ref()) })
                            else {
                                delivery.dispose::<false, B>(keyed.ud, keyed.state);
                                continue 'drain;
                            };
                            let output = slot::raw::Vacant::new(&mut storage);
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
                schedule.resume |= quota.remaining() < start;
            }
            if quota.remaining() == before {
                break Ok(());
            }
        };
        let (backend, _, _, _, _, _) = unsafe { mode.parts() };
        let more = backend.has_pending() || backend.can_resume() || backend.has_changes();
        let drain = if more { Drain::Pending } else { Drain::Drained };
        match result {
            Ok(()) => Ok((ControlFlow::Continue(drain), status)),
            Err(fault) => Err(Failure::Completion(fault::Dispatch { drain, fault })),
        }
    }

    pub fn finish<
        'd,
        const STOP: bool,
        const RESUME: bool,
        O,
        D,
        F,
        A,
        B,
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
    >(
        owner: &mut O,
    ) -> Result<(), shutdown::Cause<Fault<F>, PollCause>>
    where
        C::Context: 'd,
        E: entry::Context<Outbound = A::Outbound, Handle = Handle, Failure = F::AcceptFailure>,
        E::Writer: retry::Context<Outcome = Result<F::Length, Errno>, Unit = Result<(), Errno>>,
        F: host::Flight<
                Key = Key<C>,
                Fault = NativeFault<C, F, A, Control, Selection, Limit, Returned, Overflow, Class>,
                Reported = NativeReport<C, F, A, PollCause, CancelFailure, Missing, Creation>,
            >,
        F::Observation: for<'a> From<&'a C::Observation>,
        F::Fault: Copy,
        C::Observation: complete::Capture<fault::Echo<Key<C>>, A::Physical, Flow>,
        A: table::Slots<
                F,
                Index = <Slots<C> as change::raw::Slots>::Index,
                Capacity = <Slots<C> as change::raw::Slots>::Capacity,
                Physical = Slot<C>,
                Accepted = <Slots<C> as table::raw::Slots>::Accepted,
            > + AsRef<D::Driver<'d>>,
        D::Driver<'d>: Access<provided::raw::Root<'d, Token<C>, B, ()>, F::Exhausted>,
        B: buffer::raw::Fixed<Token<C>> + 'd,
        Token<C>: 'd,
        Creation: From<Create>,
        F::SocketFailure: From<Create>,
        Self: table::Retire<'d, A::Retirement>,
        F::Reported:
            From<<<Self as table::Retire<'d, A::Retirement>>::Output as IntoIterator>::Item>,
        D: host::raw::Drain<Key = Key<C>, Flight<'d> = F, Reported = F::Reported> + 'd,
        PollCause: From<<Self as ready::Backend<C>>::Failure>,
        <Self as ready::Backend<C>>::Failure: Copy,
        O: engine::raw::Owner<'d, Self, D, A>,
    {
        // SAFETY: all parts are the original native engine and its generation owners.
        let (backend, flights, files, report, source, pending) = unsafe { owner.parts() };
        let reactor = match backend.quiesce() {
            Ok(()) => None,
            Err(ready::Failures { first, rest }) => {
                report.report(event::Reclaimed::Reactor(first.into()));
                for cause in rest.into_iter().flatten() {
                    report.report(event::Reclaimed::Reactor(cause.into()));
                }
                Some(first)
            }
        };
        let mut delivery = Delivery {
            engine: backend,
            flights,
            files,
            report,
        };
        let mut done = None;
        while let Some(entry) = delivery.engine.pending.pop_front() {
            let (complete::Dequeued::Emit(value) | complete::Dequeued::Reclaim(value)) = entry;
            if let Err(cause) = delivery.reclaim::<RESUME, B>(value, source, pending) {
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

impl<C> Engine<C>
where
    C: ready::Driver<Context: ready::raw::Decode>,
{
    pub fn commit<'a, 'd, O, D, A, Tag>(
        owner: &'a mut O,
        quota: mem::raw::Shared<'_, Tag>,
        retry: bool,
    ) -> Result<bool, <Self as ready::Backend<C>>::Failure>
    where
        C::Context: 'a,
        O: engine::raw::Owner<'d, Self, D, A>,
        D: host::raw::Drain + 'd,
        A: AsRef<D::Driver<'d>>,
        D::Driver<'d>: engine::Pending,
    {
        // SAFETY: the owner retains this engine with its original descriptor domain.
        let (backend, _, files, _, _, _) = unsafe { owner.parts() };
        if backend.has_changes() && quota.remaining() != 0 {
            // SAFETY: all registered loans remain held by this same owner.
            unsafe {
                Poll::service(
                    backend,
                    &quota,
                    Some(time::Duration::ZERO),
                    quota.remaining(),
                    0,
                )
            }?;
        }
        backend.check()?;
        let changes = backend.has_changes();
        drop(quota);
        let pending = retry || files.as_ref().has_deferred();
        Ok(changes || pending)
    }
}
