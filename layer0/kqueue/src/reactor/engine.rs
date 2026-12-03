use std::{
    convert::Infallible,
    mem::MaybeUninit,
    ops::{self, ControlFlow},
    task, time,
};

use dope_sys::{
    Budget, Buffer as _, Errno,
    engine::{
        self, Drain, Failure, Mode, Pending as _, admit, admit::Admit as _, register, shutdown,
    },
    io::{
        Close,
        fd::Fd as _,
        reactor::{
            Full, complete,
            complete::{Capture as _, Queue as _, flags::Flow},
            event::{self, Entry, Item, Kind, Report as _, fault, kind},
            read,
            ready::{
                self, Backend as _, Failure as _, Poll as _,
                delivery::entry,
                store::{self, Create, State as _, submit},
            },
            retry,
            retry::State as _,
        },
        request,
        socket::{self, Prepare as _, addr, option},
    },
    memory::{
        self,
        buffer::{Access, Pool},
    },
    probe::Stopped,
    table::{
        self, Files as _, change,
        change::{Changes as _, Delete as _},
        closed,
        reclaim::{self, Item as _, Queue as _, View},
        registry::{self, Query, State as _},
        token::host,
    },
};
use o3::{
    buffer::{self, bytes::bounded, storage::provided},
    depot::{capacity::Limit, map::Plan},
    mem::{self, slot},
};

use crate::{
    Backend, Completion, Keyed,
    reactor::{CAPACITY, Guard, Key, Owned, Slot, Slots, state},
    sockets::Handle,
};

type Token<C> = <Engine<C> as engine::Buffer>::Token;
type Fault<F> = <F as host::Flight>::Fault;

type NativeFault<C, F, A, Control, Selection, Limit, Returned, Overflow, Class> = fault::Fault<
    <F as host::Flight>::Observation,
    fault::Subject<
        <F as host::Flight>::Token,
        Control,
        fault::Echo<Key<C>>,
        <A as table::Slots<F>>::Index,
    >,
    fault::Violation<
        Selection,
        fault::Echo<Key<C>>,
        <F as host::Flight>::Length,
        Limit,
        Returned,
        <A as table::Slots<F>>::Index,
        Overflow,
        <A as table::Slots<F>>::Capacity,
        Class,
    >,
>;
type NativeReport<C, F, A, PollCause, CancelFailure, Missing, Create> = event::Reclaimed<
    <F as host::Flight>::Fault,
    PollCause,
    CancelFailure,
    <F as host::Flight>::Token,
    <A as table::Slots<F>>::Physical,
    <F as host::Flight>::AcceptFailure,
    fault::Echo<Key<C>>,
    <F as host::Flight>::Length,
    Missing,
    <A as table::Slots<F>>::Reclaimed,
    Create,
>;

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

impl<C> admit::Backend<C> for Engine<C>
where
    C: submit::Context<Handle = Handle> + admit::Context<Native = Backend, Key = Key<C>>,
    C::Inputs: request::Context<Target = Slot<C>, Outbound = C::Outbound>,
    C::Failure: From<<Self as ready::Backend<C>>::Failure>,
{
    fn try_cancel<const FAMILY: u8>(
        &mut self,
        key: C::Key,
        pending: bool,
        _slot: Option<&<C::Inputs as request::Context>::Target>,
    ) -> Result<admit::Cancelled, admit::Error<(C::Key, admit::Cause<C::Failure>)>> {
        const { assert!(FAMILY < 4) };
        if self.pending.is_terminal(key) {
            return Ok(admit::Cancelled::Queued);
        }
        if !pending {
            return Ok(admit::Cancelled::Completed);
        }
        let result = if FAMILY == 3 {
            Err(admit::Error::Rejected(admit::Cause::Absent(admit::Absent)))
        } else if FAMILY == 2 {
            retry::raw::Write::try_cancel::<C::Failure>(self.state.write(), key, &mut self.pending)
        } else {
            let family = if FAMILY == 0 {
                read::Family::Accept
            } else {
                read::Family::Recv
            };
            read::Arm::try_cancel::<C::Failure>(self.state.read(), key, family, &mut self.pending)
        };
        match result {
            Ok(()) => Ok(admit::Cancelled::Submitted),
            Err(admit::Error::Full(full)) => Err(admit::Error::Full(full)),
            Err(admit::Error::Rejected(cause)) => Err(admit::Error::Rejected((key, cause))),
        }
    }
}

impl<C: ready::Driver> ready::Backend<C> for Engine<C> {
    type Failure = <<C::Context as store::Context>::Poll as ready::Poll<
        <C::Context as store::Context>::Slots,
    >>::Failure;
    type Slot = <<C::Context as store::Context>::Slots as change::raw::Slots>::Physical;
    type Closed =
        closed::Completed<Self::Slot, <Slots<C> as table::raw::Slots>::Missing, Self::Failure>;
    fn try_new(
        recv: <<C::Context as store::Context>::Pool as Pool>::Layout,
        slots: <<C::Context as store::Context>::Slots as table::raw::Slots>::Layout,
        plan: Plan,
        capacity: <C::Queue as complete::Queue>::Capacity,
    ) -> Result<
        (
            Self,
            <<C::Context as store::Context>::Pool as Pool>::Context,
        ),
        Create,
    > {
        let (recv, context) = <<C::Context as store::Context>::Pool as Pool>::try_new(recv)
            .map_err(Create::Buffer)?;
        let reads = <<C::Context as store::Context>::Reads as registry::State<
            Slots<C>,
            <C::Context as store::Context>::Read,
        >>::try_new(plan)
        .map_err(Create::Allocation)?;
        let retries = <<C::Context as store::Context>::Writes as retry::State<
            <C::Context as store::Context>::Pending,
        >>::try_new(plan)
        .map_err(Create::Allocation)?;
        let pending = C::Queue::try_new(capacity).map_err(Create::Queue)?;
        let files =
            <<C::Context as store::Context>::Files as table::Files<Slots<C>>>::try_new(slots)
                .map_err(Create::Allocation)?;
        let poll = <<C::Context as store::Context>::Poll as ready::Poll<Slots<C>>>::try_new()
            .map_err(Create::Reactor)?;
        Ok((
            Self {
                state: C::State::new(retries, files, poll, reads, recv),
                pending,
            },
            context,
        ))
    }

    fn state(&self) -> &C::State {
        &self.state
    }

    fn state_mut(&mut self) -> &mut C::State {
        &mut self.state
    }

    fn cursor(&mut self) -> usize {
        self.state.edit().poll.next_lane()
    }

    fn change_len(&self) -> usize {
        self.state.view().files.changes().len()
    }

    fn available(&self) -> usize {
        self.pending.available()
    }

    fn has_changes(&self) -> bool {
        !self.state.view().files.changes().is_empty()
    }

    fn has_pending(&self) -> bool {
        !self.pending.is_empty()
    }

    fn can_resume(&self) -> bool {
        self.state.view().reads.can_resume()
    }

    fn check(&self) -> Result<(), Self::Failure> {
        self.state.view().poll.check()
    }

    fn quiesce<'a>(&'a mut self) -> Result<(), ready::Failures<Self::Failure>>
    where
        C::Context: 'a,
    {
        self.check()?;
        let parts = self.state.edit();
        if let ops::ControlFlow::Break(()) = parts.poll.execute(
            || {
                let reads = parts.reads.files().map(|id| (id, change::Filter::Read));
                let writes = parts.retries.files().map(|id| (id, change::Filter::Write));
                parts.files.try_delete(reads.chain(writes))?.commit();
                Ok::<(), change::Index<_>>(())
            },
            Self::Failure::backing,
        ) {
            return parts.poll.check().map_err(ready::Failures::from);
        }
        parts.poll.revoke(parts.files)?;
        parts.reads.clear();
        parts.retries.clear();
        Ok(())
    }

    fn close<'a>(&'a mut self, slot: Self::Slot) -> Self::Closed
    where
        C::Context: 'a,
    {
        if let Some(raw) = self.state.view().files.raw(slot) {
            let parts = self.state.edit();
            match parts.poll.execute(
                || parts.reads.remove_fd(raw, parts.files),
                Self::Failure::backing,
            ) {
                ops::ControlFlow::Continue(Some(target)) => self.pending.suppress(target),
                ops::ControlFlow::Continue(None) | ops::ControlFlow::Break(()) => {}
            }
            if !self.state.view().poll.is_failed() {
                match retry::raw::Write::take_fd(&mut self.state.write(), raw) {
                    ops::ControlFlow::Continue(Some(target)) => self.pending.suppress(target),
                    ops::ControlFlow::Continue(None) | ops::ControlFlow::Break(()) => {}
                }
            }
        }
        let file = self.state.edit().files.close(slot);
        closed::Completed {
            slot,
            file,
            reactor: self.check(),
        }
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

impl<C, const N: usize> admit::raw::Socket<C, N> for Engine<C>
where
    C: submit::Context<Handle = Handle> + admit::Context<Native = Backend, Key = Key<C>>,
    C::Inputs: request::Context<Target = Slot<C>, Outbound = C::Outbound>,
{
    unsafe fn connect<I, O>(
        &mut self,
        input: I,
        slot: Slot<C>,
        options: Option<(Limit<N>, O)>,
        address: addr::Addr<'_>,
        retry: &mut bool,
    ) -> Result<C::Output, C::Error>
    where
        C: admit::raw::Flight<I>,
        <C as admit::Context>::Key: for<'a> From<&'a C::Reserved>,
        O: option::Cursor,
    {
        // SAFETY: native admission does not touch the host's exclusively lent free list.
        let front = unsafe { C::front(input) }?;
        let permit = match self.try_admit() {
            Ok(permit) => permit,
            Err(full) => {
                *retry = true;
                return Err(full.into());
            }
        };
        if let Some((_, options)) = options {
            permit.state.set(slot, Some(options))?;
        }
        let reserved: C::Reserved = front.into();
        // SAFETY: the caller retains the exact address and descriptor until completion.
        unsafe {
            admit::raw::Retain::<C>::connect(
                permit,
                slot,
                address,
                <<C as admit::Context>::Key as From<&C::Reserved>>::from(&reserved),
            )
        };
        Ok(reserved.into())
    }

    unsafe fn tune<I, O, D, R, E>(
        &mut self,
        _input: I,
        fd: D,
        slot: Slot<C>,
        options: Option<(Limit<N>, O)>,
        _retry: &mut bool,
    ) -> Result<R, E>
    where
        C: admit::raw::Flight<I>,
        <C as admit::Context>::Key: for<'a> From<&'a C::Reserved>,
        O: option::Cursor,
        R: From<D> + From<(D, C::Output, <C::Native as admit::Native>::Permit)>,
        E: From<(D, C::Error)>,
    {
        match self.state.set(slot, options.map(|(_, options)| options)) {
            Ok(()) => Ok(fd.into()),
            Err(cause) => Err((fd, C::Error::from(cause)).into()),
        }
    }

    unsafe fn peer<I, D, R, E>(
        &mut self,
        _input: I,
        fd: D,
        slot: Slot<C>,
        _retry: &mut bool,
    ) -> Result<R, E>
    where
        C: admit::raw::Flight<I>,
        <C as admit::Context>::Key: for<'a> From<&'a C::Reserved>,
        R: From<(D, u32)> + From<(D, C::Output, <C::Native as admit::Native>::Permit)>,
        E: From<(D, C::Error)>,
    {
        let Some(native) = self.state.view().files.borrow(slot) else {
            return Err((fd, C::Error::from(Errno::BAD_DESCRIPTOR)).into());
        };
        match Backend::peer_uid(native) {
            Ok(uid) => Ok((fd, uid).into()),
            Err(cause) => Err((fd, C::Error::from(cause)).into()),
        }
    }
}

impl<C: ready::Driver<Context: ready::raw::Decode>> Engine<C> {
    /// # Safety
    /// Registered storage and kernel identities stay live for this driver's flights.
    unsafe fn poll<'a, Tag>(
        &'a mut self,
        quota: &mem::raw::Shared<'_, Tag>,
        span: Option<time::Duration>,
        changes: usize,
        done: usize,
    ) -> Result<bool, <Self as ready::Backend<C>>::Failure>
    where
        C::Context: 'a,
    {
        let mut edits = quota.lease_up_to::<Tag>(changes.min(self.change_len()));
        let cap = done
            .min(quota.remaining())
            .min(self.available())
            .min(CAPACITY);
        let mut done = quota.lease_up_to::<Tag>(cap);
        unsafe { ready::raw::Poll::wait(self, span, &mut edits, &mut done) }?;
        Ok(cap == 0 || done.remaining() == 0)
    }
}

impl<C: ready::Driver> ready::raw::Poll<C> for Engine<C>
where
    C::Context: ready::raw::Decode,
{
    unsafe fn resume<'a>(
        &'a mut self,
        budget: &mut impl Budget,
    ) -> Result<ControlFlow<()>, Self::Failure>
    where
        C::Context: 'a,
    {
        loop {
            self.check()?;
            let blocked = {
                let Some(vacant) = self.pending.vacant() else {
                    break;
                };
                let Some(take) = budget.take() else { break };
                let Some(item) = self.state.edit().reads.pop_resume() else {
                    break;
                };
                take.commit();
                match self.state.poll(Query::Exact(item)) {
                    Some(poll) => unsafe { read::raw::Poll::resume(poll, vacant) }.is_break(),
                    None => false,
                }
            };
            if blocked {
                self.check()?;
                return Ok(ControlFlow::Break(()));
            }
        }
        Ok(ControlFlow::Continue(()))
    }

    unsafe fn wait<'a>(
        &'a mut self,
        timeout: Option<time::Duration>,
        changes: &mut impl Budget,
        done: &mut impl Budget,
    ) -> Result<(), Self::Failure>
    where
        C::Context: 'a,
    {
        self.check()?;
        let mut events = <<C::Context as store::Context>::Poll as ready::Poll<Slots<C>>>::storage();
        let cap = done.remaining();
        let limit = changes.remaining();
        let edits = limit != 0 && self.has_changes();
        if cap == 0 && !edits {
            return Ok(());
        }
        let timeout = if cap == 0 || self.change_len() > limit {
            Some(time::Duration::ZERO)
        } else {
            timeout
        };
        let ready = {
            let parts = self.state.edit();
            parts
                .poll
                .wait(parts.files, &mut events, cap, timeout, changes)?
        };
        for event in ready {
            let Some(vacant) = self.pending.vacant() else {
                break;
            };
            let Some(take) = done.take() else { break };
            take.commit();
            unsafe { state::dispatch::<C>(&mut self.state, vacant, event) };
            self.check()?;
        }
        Ok(())
    }
}

impl<C> engine::raw::Poll for Engine<C>
where
    C: ready::Driver<Context: ready::raw::Decode>,
    <Self as ready::Backend<C>>::Failure: Copy + Eq,
{
    type Context = C::Context;
    type Error = <Self as ready::Backend<C>>::Failure;

    unsafe fn wait<'a, Tag>(
        &'a mut self,
        quota: mem::raw::Shared<'_, Tag>,
        timeout: Option<time::Duration>,
        busy: bool,
    ) -> Result<(), Self::Error>
    where
        C::Context: 'a,
    {
        let left = quota.remaining();
        if left == 0 {
            return self.check();
        }
        let cursor = self.cursor();
        let span = if self.has_pending() || busy || self.can_resume() {
            Some(time::Duration::ZERO)
        } else {
            timeout
        };
        if cursor == 2 {
            let span = if self.has_changes() {
                Some(time::Duration::ZERO)
            } else {
                span
            };
            unsafe { self.poll(&quota, span, 0, left) }?;
            unsafe { self.poll(&quota, Some(time::Duration::ZERO), quota.remaining(), 0) }?;
        } else {
            unsafe { self.poll(&quota, span, left, left) }?;
        }
        Ok(())
    }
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
{
    fn resolve<
        'd,
        'event,
        F,
        A,
        G,
        B,
        R,
        Control,
        Selection,
        Limit,
        Returned,
        Overflow,
        Class,
        PollCause,
        CancelFailure,
        Missing,
        Create,
    >(
        &mut self,
        key: Key<C>,
        state: Completion<E, Token<C>>,
        flight: F,
        files: &A,
        report: &mut R,
        output: slot::raw::Vacant<'event, event::raw::Completion<'d, F>>,
    ) -> Result<
        slot::Occupied<'event, event::raw::Completion<'d, F>>,
        Stopped<Option<Token<C>>, Fault<F>>,
    >
    where
        C::Context: 'd,
        E: entry::Context<Outbound = A::Outbound, Handle = Handle, Failure = F::AcceptFailure>,
        E::Reader: read::Context<Slots = Slots<C>, Key = Key<C>, Flow = Flow>,
        E::Writer: retry::Context<Outcome = Result<F::Length, Errno>, Unit = Result<(), Errno>>,
        F: host::Flight<
                Key = Key<C>,
                Fault = NativeFault<C, F, A, Control, Selection, Limit, Returned, Overflow, Class>,
                Reported = NativeReport<C, F, A, PollCause, CancelFailure, Missing, Create>,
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
        Create: From<socket::Create>,
        F::SocketFailure: From<socket::Create>,
        R: event::Report<Event = F::Reported>,
        Self: table::Retire<'d, A::Retirement>,
        F::Reported:
            From<<<Self as table::Retire<'d, A::Retirement>>::Output as IntoIterator>::Item>,
    {
        let observed = flight.kind();
        let state = match (state, kind::Shape::from(observed)) {
            (Completion::AcceptSuccess { accepted, flow }, kind::Shape::Accept(proof)) => {
                return Ok(output.insert(event::raw::Completion::accepted(
                    flight,
                    proof,
                    flow,
                    Ok(accepted),
                    files,
                )));
            }
            (Completion::AcceptFailure { failure, flow }, kind::Shape::Accept(proof)) => {
                return Ok(output.insert(event::raw::Completion::accepted(
                    flight,
                    proof,
                    flow,
                    Err(failure),
                    files,
                )));
            }
            (Completion::RecvData { flow, buffer }, kind::Shape::Recv(proof)) => {
                let vacant = match files.as_ref().owners().try_vacant() {
                    Ok(vacant) => vacant,
                    Err(full) => {
                        let len = buffer.len();
                        return Err(Stopped {
                            state: Some(buffer),
                            cause: fault::Fault {
                                observation: (&C::Observation::receive(
                                    fault::Echo::new(key),
                                    len,
                                    flow,
                                ))
                                    .into(),
                                subject: fault::Subject::Target(flight.reject(Flow::Last)),
                                violation: fault::Violation::Provided(full),
                            },
                        });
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
            (Completion::RecvControl { result, flow }, kind::Shape::Recv(proof)) => {
                return Ok(output.insert(event::raw::Completion::control(
                    flight,
                    proof,
                    flow,
                    result,
                    files.as_ref(),
                )));
            }
            (Completion::Send { result }, kind::Shape::Send(proof)) => {
                let entry = Entry::new(flight, proof, Flow::Last);
                return Ok(output.insert(Kind::Send(entry.with_value(result)).into()));
            }
            (Completion::Send { result }, kind::Shape::SendOwned(proof)) => {
                return Ok(output.insert(Kind::SendOwned(flight.owned(proof, result)).into()));
            }
            (Completion::Connect { result }, kind::Shape::Connect(proof)) => {
                let entry = Entry::new(flight, proof, Flow::Last);
                return Ok(output.insert(
                    Kind::Connect(entry.with_value(result.map_err(event::Connect::Connect))).into(),
                ));
            }
            (Completion::Create { slot, result }, kind::Shape::Socket(proof)) => {
                let entry = Entry::new(flight, proof, Flow::Last);
                let queued: A::Physical = Into::<A::Physical>::into(slot);
                let creation = match files.creation(entry.token()) {
                    Some(creation) if Into::<A::Physical>::into(*creation.as_ref()) == queued => {
                        creation
                    }
                    creation => {
                        let resolved: Option<A::Physical> = creation
                            .as_ref()
                            .map(|creation| Into::<A::Physical>::into(*creation.as_ref()));
                        if let Some(creation) = creation {
                            files.fail_create(creation);
                        }
                        let failure = fault::Fault {
                            observation: (&C::Observation::creation(
                                fault::Echo::new(key),
                                queued,
                                resolved,
                            ))
                                .into(),
                            subject: fault::Subject::Target(entry.token().into()),
                            violation: fault::Violation::Slot,
                        };
                        return self.dispose::<F, A, G, B, R, _, Control, Selection, Limit, Returned,
                            Overflow, Class, PollCause, CancelFailure, Missing, Create>(
                            key, Completion::Create { slot, result }, files, report, Err(failure),
                        );
                    }
                };
                let handle = match result {
                    Ok(handle) => handle,
                    Err(error) => {
                        files.fail_create(creation);
                        return Ok(
                            output.insert(Kind::Socket(entry.with_value(Err(error.into()))).into())
                        );
                    }
                };
                if let Err(cause) = self
                    .state
                    .edit()
                    .files
                    .install(Into::<Owned<C>>::into(slot), handle)
                {
                    files.fail_create(creation);
                    let view = files.retirement();
                    table::Retire::drain(self, view, view.pending(), report);
                    report.report(event::Reclaimed::Socket {
                        echo: fault::Echo::new(key),
                        slot: queued,
                        result: Ok(()),
                        close: None,
                    });
                    return Err(Stopped {
                        state: None,
                        cause: fault::Fault {
                            observation: (&C::Observation::creation(
                                fault::Echo::new(key),
                                queued,
                                Some(queued),
                            ))
                                .into(),
                            subject: fault::Subject::Target(entry.token().into()),
                            violation: fault::Violation::Install(cause),
                        },
                    });
                }
                return Ok(
                    output.insert(Kind::Socket(entry.with_value(files.created(creation))).into())
                );
            }
            (Completion::Open { result }, kind::Shape::Open(proof)) => {
                let entry = Entry::new(flight, proof, Flow::Last);
                return Ok(output.insert(Kind::Open(entry.with_value(result)).into()));
            }
            (Completion::Write { result }, kind::Shape::Write(proof)) => {
                let entry = Entry::new(flight, proof, Flow::Last);
                return Ok(output.insert(Kind::Write(entry.with_value(result)).into()));
            }
            (Completion::Read { result }, kind::Shape::Read(proof)) => {
                let entry = Entry::new(flight, proof, Flow::Last);
                return Ok(output.insert(Kind::Read(entry.with_value(result)).into()));
            }
            (Completion::Sync { result }, kind::Shape::Sync(proof)) => {
                let entry = Entry::new(flight, proof, Flow::Last);
                return Ok(output.insert(Kind::Sync(entry.with_value(result)).into()));
            }
            (state, _) => state,
        };
        let expected = match &state {
            Completion::AcceptSuccess { .. } | Completion::AcceptFailure { .. } => {
                kind::Native::Accept
            }
            Completion::RecvData { .. } | Completion::RecvControl { .. } => kind::Native::Recv,
            Completion::Send { .. } => kind::Native::Send,
            Completion::Connect { .. } => kind::Native::Connect,
            Completion::Create { .. } => kind::Native::Socket,
            Completion::Open { .. } => kind::Native::Open,
            Completion::Write { .. } => kind::Native::Write,
            Completion::Read { .. } => kind::Native::Read,
            Completion::Sync { .. } => kind::Native::Sync,
        };
        let failure = fault::Fault {
            observation: (&C::Observation::operation(fault::Echo::new(key))).into(),
            subject: fault::Subject::Target(flight.reject(Flow::Last)),
            violation: fault::Violation::Operation { expected, observed },
        };
        self.dispose::<F, A, G, B, R, _, Control, Selection, Limit, Returned,
                            Overflow, Class, PollCause, CancelFailure, Missing, Create>(key, state, files, report, Err(failure))
    }
    fn dispose<
        'd,
        F,
        A,
        G,
        B,
        R,
        T,
        Control,
        Selection,
        Limit,
        Returned,
        Overflow,
        Class,
        PollCause,
        CancelFailure,
        Missing,
        Create,
    >(
        &mut self,
        key: Key<C>,
        state: Completion<E, Token<C>>,
        files: &A,
        report: &mut R,
        result: Result<T, Fault<F>>,
    ) -> Result<T, Stopped<Option<Token<C>>, Fault<F>>>
    where
        C::Context: 'd,
        E: entry::Context<Outbound = A::Outbound, Handle = Handle, Failure = F::AcceptFailure>,
        E::Reader: read::Context<Slots = Slots<C>, Key = Key<C>, Flow = Flow>,
        E::Writer: retry::Context<Outcome = Result<F::Length, Errno>, Unit = Result<(), Errno>>,
        F: host::Flight<
                Key = Key<C>,
                Fault = NativeFault<C, F, A, Control, Selection, Limit, Returned, Overflow, Class>,
                Reported = NativeReport<C, F, A, PollCause, CancelFailure, Missing, Create>,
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
        Create: From<socket::Create>,
        F::SocketFailure: From<socket::Create>,
        R: event::Report<Event = F::Reported>,
        Self: table::Retire<'d, A::Retirement>,
        F::Reported:
            From<<<Self as table::Retire<'d, A::Retirement>>::Output as IntoIterator>::Item>,
    {
        let echo = fault::Echo::new(key);
        let (buffer, event) = match state {
            Completion::AcceptSuccess { accepted, flow } => (
                None,
                event::Reclaimed::Accept {
                    echo,
                    result: Ok(files.abandon(accepted)),
                    flow,
                },
            ),
            Completion::AcceptFailure { failure, flow } => (
                None,
                event::Reclaimed::Accept {
                    echo,
                    result: Err(failure),
                    flow,
                },
            ),
            Completion::RecvData { flow, buffer } => {
                let len = buffer.len();
                (
                    Some(buffer),
                    event::Reclaimed::Recv {
                        echo,
                        result: Ok(len),
                        flow,
                    },
                )
            }
            Completion::RecvControl { result, flow } => (
                None,
                event::Reclaimed::Recv {
                    echo,
                    result: result.map(|()| 0),
                    flow,
                },
            ),
            Completion::Send { result } => (None, event::Reclaimed::Send { echo, result }),
            Completion::Connect { result } => (
                None,
                event::Reclaimed::Connect {
                    echo,
                    result: result.map_err(event::Connect::Connect),
                },
            ),
            Completion::Create { slot, result } => {
                let (result, close) = match result {
                    Ok(handle) => (
                        Ok(()),
                        Some(Backend::close::<Errno>(Backend::into_fd(handle))),
                    ),
                    Err(error) => (Err(error.into()), None),
                };
                (
                    None,
                    event::Reclaimed::Socket {
                        echo,
                        slot: Into::<A::Physical>::into(slot),
                        result,
                        close,
                    },
                )
            }
            Completion::Open { result } => {
                let (result, close) = match result {
                    Ok(fd) => (Ok(()), Some(Backend::close::<Errno>(fd))),
                    Err(errno) => (Err(errno), None),
                };
                (
                    None,
                    event::Reclaimed::Open {
                        echo,
                        result,
                        close,
                    },
                )
            }
            Completion::Write { result } => (None, event::Reclaimed::Write { echo, result }),
            Completion::Read { result } => (None, event::Reclaimed::Read { echo, result }),
            Completion::Sync { result } => (None, event::Reclaimed::Sync { echo, result }),
        };
        let result = match result {
            Ok(value) => {
                if let Some(buffer) = buffer {
                    // SAFETY: the decoder retains the buffer's original engine and reference.
                    unsafe { memory::raw::Release::release(self, buffer) };
                    files.as_ref().release();
                }
                Ok(value)
            }
            Err(cause) => Err(Stopped {
                state: buffer,
                cause,
            }),
        };
        let view = files.retirement();
        table::Retire::drain(self, view, view.pending(), report);
        report.report(event);
        result
    }
    fn reclaim<
        'd,
        const RESUME: bool,
        D,
        F,
        A,
        G,
        B,
        R,
        Control,
        Selection,
        Limit,
        Returned,
        Overflow,
        Class,
        PollCause,
        CancelFailure,
        Missing,
        Create,
    >(
        &mut self,
        entry: complete::Dequeued<crate::Event<E, Token<C>>>,
        flights: &'d D,
        files: &A,
        report: &mut R,
        source: &mut Option<register::Source<'d>>,
        pending: &mut bool,
    ) -> Result<(), Fault<F>>
    where
        C::Context: 'd,
        E: entry::Context<Outbound = A::Outbound, Handle = Handle, Failure = F::AcceptFailure>,
        E::Reader: read::Context<Slots = Slots<C>, Key = Key<C>, Flow = Flow>,
        E::Writer: retry::Context<Outcome = Result<F::Length, Errno>, Unit = Result<(), Errno>>,
        F: host::Flight<
                Key = Key<C>,
                Fault = NativeFault<C, F, A, Control, Selection, Limit, Returned, Overflow, Class>,
                Reported = NativeReport<C, F, A, PollCause, CancelFailure, Missing, Create>,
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
        Create: From<socket::Create>,
        F::SocketFailure: From<socket::Create>,
        R: event::Report<Event = F::Reported>,
        Self: table::Retire<'d, A::Retirement>,
        F::Reported:
            From<<<Self as table::Retire<'d, A::Retirement>>::Output as IntoIterator>::Item>,
        D: host::raw::Drain<Key = Key<C>, Flight<'d> = F, Driver<'d> = G> + 'd,
    {
        let (complete::Dequeued::Emit(done) | complete::Dequeued::Reclaim(done)) = entry;
        let Some(Keyed { ud: key, state }) = done.0 else {
            let view = files.retirement();
            table::Retire::drain(self, view, view.pending(), report);
            let owned = source.take().is_some();
            if RESUME && owned {
                *pending = true;
            } else {
                report.report(event::Reclaimed::Shutdown);
            }
            return Ok(());
        };
        let mut result = Ok(());
        match &state {
            Completion::AcceptSuccess { flow, .. }
            | Completion::AcceptFailure { flow, .. }
            | Completion::RecvData { flow, .. }
            | Completion::RecvControl { flow, .. } => {
                // SAFETY: the paired native queue supplied this result; end preserves its flow.
                if let Some(flight) = unsafe { flights.bind(key, files.as_ref()) } {
                    flight.end(*flow);
                }
            }
            Completion::Create { slot, .. } => {
                // SAFETY: this paired native creation result is terminal for its flight.
                if let Some(flight) = unsafe { flights.bind(key, files.as_ref()) } {
                    let observed = flight.kind();
                    match kind::Shape::from(observed) {
                        kind::Shape::Socket(proof) => {
                            let target = flight.target(proof);
                            let creation = files.creation(target);
                            flight.finish();
                            let resolved = creation
                                .as_ref()
                                .map(|creation| Into::<A::Physical>::into(*creation.as_ref()));
                            if resolved != Some(Into::<A::Physical>::into(*slot)) {
                                result = Err(fault::Fault {
                                    observation: (&C::Observation::creation(
                                        fault::Echo::new(key),
                                        Into::<A::Physical>::into(*slot),
                                        resolved,
                                    ))
                                        .into(),
                                    subject: fault::Subject::Target(target.into()),
                                    violation: fault::Violation::Slot,
                                });
                            }
                            if let Some(creation) = creation {
                                files.fail_create(creation);
                            }
                        }
                        _ => {
                            result = Err(fault::Fault {
                                observation: (&C::Observation::operation(fault::Echo::new(key)))
                                    .into(),
                                subject: fault::Subject::Target(flight.reject(Flow::Last)),
                                violation: fault::Violation::Operation {
                                    expected: kind::Native::Socket,
                                    observed,
                                },
                            });
                        }
                    }
                }
            }
            Completion::Send { .. }
            | Completion::Connect { .. }
            | Completion::Open { .. }
            | Completion::Write { .. }
            | Completion::Read { .. }
            | Completion::Sync { .. } => {
                // SAFETY: this paired native scalar result is terminal for its flight.
                if let Some(flight) = unsafe { flights.bind(key, files.as_ref()) } {
                    flight.finish();
                }
            }
        }
        match self.dispose::<F, A, G, B, R, _, Control, Selection, Limit, Returned,
                            Overflow, Class, PollCause, CancelFailure, Missing, Create>(key, state, files, report, result) {
            Ok(()) => Ok(()),
            Err(Stopped { state, cause }) => {
                if let Some(buffer) = state {
                    // SAFETY: reclamation retains this same engine and receive reference.
                    unsafe { memory::raw::Release::release(self, buffer) };
                    files.as_ref().release();
                }
                Err(cause)
            }
        }
    }
}

impl<C, E> Engine<C>
where
    C: ready::Driver,
    C::Context: store::Exec<Event = crate::Event<E, Token<C>>>,
    <C::Context as store::Context>::Files: table::Files<Slots<C>, Handle = Handle>,
    E: entry::Context<Outbound: Into<Owned<C>>>,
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
        Create,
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
        E::Reader: read::Context<Slots = Slots<C>, Key = Key<C>, Flow = Flow>,
        E::Writer: retry::Context<Outcome = Result<F::Length, Errno>, Unit = Result<(), Errno>>,
        F: host::Flight<
                Key = Key<C>,
                Fault = NativeFault<C, F, A, Control, Selection, Limit, Returned, Overflow, Class>,
                Reported = NativeReport<C, F, A, PollCause, CancelFailure, Missing, Create>,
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
        Create: From<socket::Create>,
        F::SocketFailure: From<socket::Create>,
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
        let mut resume = true;
        let mut kernel = true;
        let result = 'turn: loop {
            let mut before = quota.remaining();
            if before == 0 {
                break Ok(());
            }
            let mut step = 0usize;
            while step < 4 && quota.remaining() != 0 {
                let lane = cursor.wrapping_add(step) % 4;
                step = step.wrapping_add(1);
                if lane == 0 {
                    if resume {
                        let mut budget =
                            quota.lease_up_to::<event::raw::Completion<'d, F>>(quota.remaining());
                        let (backend, _, _, _, _, _) = unsafe { mode.parts() };
                        resume = unsafe { ready::raw::Poll::resume(backend, &mut budget) }
                            .map_err(Failure::Native)?
                            .is_continue();
                        if !resume {
                            before = before.saturating_sub(1);
                        }
                    }
                    continue;
                }
                if lane == 1 {
                    let left = quota.remaining();
                    let done = if step < 4 {
                        step = step.wrapping_add(1);
                        left
                    } else {
                        0
                    };
                    let (backend, _, _, _, _, _) = unsafe { mode.parts() };
                    if kernel || backend.has_changes() {
                        kernel =
                            unsafe { backend.poll(quota, Some(time::Duration::ZERO), left, done) }
                                .map_err(Failure::Native)?;
                    }
                    continue;
                }
                if lane == 2 {
                    if kernel {
                        let (backend, _, _, _, _, _) = unsafe { mode.parts() };
                        kernel = unsafe {
                            backend.poll(quota, Some(time::Duration::ZERO), 0, quota.remaining())
                        }
                        .map_err(Failure::Native)?;
                    }
                    continue;
                }
                let start = quota.remaining();
                let drained = {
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
                    'drain: loop {
                        let Some(take) = budget.take() else {
                            break Ok(ControlFlow::Continue(()));
                        };
                        let mut storage = MaybeUninit::uninit();
                        let event = {
                            let (backend, flights, files, report, source, deferred) =
                                unsafe { mode.parts() };
                            let Some(entry) = backend.pending.pop_front() else {
                                break Ok(ControlFlow::Continue(()));
                            };
                            take.commit();
                            let output = slot::raw::Vacant::new(&mut storage);
                            let keyed = match entry {
                                entry @ complete::Dequeued::Reclaim(_) => {
                                    match backend.reclaim::<false, D, F, A, G, B, _, Control, Selection, Limit, Returned,
                                        Overflow, Class, PollCause, CancelFailure, Missing, Create>(
                                        entry, flights, &files, report, source, deferred,
                                    ) {
                                        Ok(()) => continue 'drain,
                                        Err(error) => break 'drain Err(error),
                                    }
                                }
                                complete::Dequeued::Emit(crate::Event(Some(keyed))) => keyed,
                                complete::Dequeued::Emit(crate::Event(None)) => {
                                    *source = None;
                                    status = M::observed(observer);
                                    continue 'drain;
                                }
                            };
                            let Keyed { ud: key, state } = keyed;
                            // SAFETY: resolve preserves this paired queue result's flow and custody.
                            let resolved = match unsafe { flights.bind(key, files.as_ref()) } {
                                Some(bound) => {
                                    backend.resolve(key, state, bound, &files, report, output)
                                }
                                None => {
                                    match backend.dispose::<F, A, G, B, _, (), Control, Selection, Limit, Returned,
                                        Overflow, Class, PollCause, CancelFailure, Missing, Create>(
                                        key, state, &files, report, Ok(()),
                                    ) {
                                        Ok(()) => continue 'drain,
                                        Err(error) => Err(error),
                                    }
                                }
                            };
                            match resolved {
                                Ok(event) => event,
                                Err(Stopped { state, cause }) => {
                                    if let Some(buffer) = state {
                                        unsafe { memory::raw::Release::release(backend, buffer) };
                                        files.as_ref().release();
                                    }
                                    break Err(cause);
                                }
                            }
                        };
                        if let ControlFlow::Break(value) = M::emit(mode, event, work, pending) {
                            break Ok(ControlFlow::Break(value));
                        }
                    }
                };
                match drained {
                    Ok(ControlFlow::Continue(())) => resume |= quota.remaining() < start,
                    Ok(ControlFlow::Break(value)) => {
                        return Ok((ControlFlow::Break(value), status));
                    }
                    Err(error) => break 'turn Err(error),
                }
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
            unsafe { backend.poll(&quota, Some(time::Duration::ZERO), quota.remaining(), 0) }?;
        }
        backend.check()?;
        let changes = backend.has_changes();
        drop(quota);
        let pending = retry || files.as_ref().has_deferred();
        Ok(changes || pending)
    }
}

impl<C, E> Engine<C>
where
    C: ready::Driver,
    C::Context: store::Exec<Event = crate::Event<E, Token<C>>>,
    <C::Context as store::Context>::Files: table::Files<Slots<C>, Handle = Handle>,
    E: entry::Context<Outbound: Into<Owned<C>>>,
{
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
        Create,
    >(
        owner: &mut O,
    ) -> Result<(), shutdown::Cause<Fault<F>, PollCause>>
    where
        C::Context: 'd,
        E: entry::Context<Outbound = A::Outbound, Handle = Handle, Failure = F::AcceptFailure>,
        E::Reader: read::Context<Slots = Slots<C>, Key = Key<C>, Flow = Flow>,
        E::Writer: retry::Context<Outcome = Result<F::Length, Errno>, Unit = Result<(), Errno>>,
        F: host::Flight<
                Key = Key<C>,
                Fault = NativeFault<C, F, A, Control, Selection, Limit, Returned, Overflow, Class>,
                Reported = NativeReport<C, F, A, PollCause, CancelFailure, Missing, Create>,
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
        Create: From<socket::Create>,
        F::SocketFailure: From<socket::Create>,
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
        let mut done = None;
        while let Some(entry) = backend.pending.pop_front() {
            if let Err(cause) = backend.reclaim::<
                RESUME, D, F, A, D::Driver<'d>, B, O::Report,
                Control, Selection, Limit, Returned, Overflow, Class,
                PollCause, CancelFailure, Missing, Create,
            >(entry, flights, &files, report, source, pending) {
                done.get_or_insert(cause);
                report.report(event::Reclaimed::Fault(cause));
            }
        }
        match (reactor, done) {
            (None, None) => {
                let view = files.retirement();
                table::Retire::drain(backend, view, view.pending(), report);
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
