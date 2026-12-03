use std::{convert::Infallible, iter, mem::MaybeUninit, num, ops::ControlFlow, os::fd, task, time};

use dope_sys::{
    Errno,
    engine::{
        self, Drain, Failure, Mode, Pending as _,
        admit::{self, Admit, Context},
        register,
        ring::{self, Backend as _},
        shutdown::{Cause, Shutdown},
    },
    io::{
        Close,
        reactor::{
            Full, complete,
            complete::Outcome as _,
            event::{self, fault},
            submit,
            submit::{Control, Poll as _, Queue as _, Ready as _},
        },
        request,
        socket::{self, addr, option, option::tuning, option::tuning::Quiesce as _},
    },
    memory::{
        self,
        buffer::{self, Access as _, provided},
    },
    ring::{
        Source, enter,
        ready::{self, Complete as _, Ready as _},
    },
    table::{
        self, reclaim,
        reclaim::{Item, Kind, Queue as _, View},
        token::{
            self, Close as _, Codec, Tuning,
            frame::{self, Decode as _},
            host,
        },
    },
};
use o3::{
    base::num::bounded,
    buffer::storage::provided::native,
    depot::capacity::Limit,
    mem::{self, slot},
};

use crate::driver::engine::envelope::Envelope;
use crate::{
    Backend,
    driver::{
        Closing, Key, shutdown,
        tuning::{Progress, Retirement, Table},
    },
    reactor::{buffers::Selected, cq::Buffer, ring::Ready, sq},
};

mod envelope;

type Target<C> = <<C as Context>::Inputs as request::Context>::Target;

type Identity<C> = <<C as ring::Context>::Token as token::Codec>::Context;
type NativeKey<C> = <Identity<C> as host::Context>::Key;
type NativeControl<C> = <Identity<C> as token::Context>::Control;
type NativeSlot<C> = <Identity<C> as token::Context>::Slot;
type NativeReturned<C> = <Identity<C> as host::Context>::Returned;
type Tune<C> = <<C as ring::Context>::Token as token::Codec>::Tuning;
type Frame<C> = <<C as ring::Context>::Token as token::Codec>::Frame;
type Subject<C, F> = fault::Subject<
    <F as host::Flight>::Token,
    NativeControl<C>,
    fault::Echo<NativeKey<C>>,
    NativeSlot<C>,
>;
type Violation<C, F, S, N, H, J> = fault::Violation<
    S,
    fault::Echo<NativeKey<C>>,
    <F as host::Flight>::Length,
    N,
    crate::error::Returned,
    NativeSlot<C>,
    <NativeSlot<C> as TryFrom<u32>>::Error,
    H,
    J,
>;
type NativeFault<C, F, S, N, H, J> =
    fault::Fault<<F as host::Flight>::Observation, Subject<C, F>, Violation<C, F, S, N, H, J>>;
type NativeReport<F, P, K, M, T, V, X> = event::Reclaimed<
    <F as host::Flight>::Fault,
    P,
    K,
    <F as host::Flight>::Token,
    T,
    <F as host::Flight>::AcceptFailure,
    fault::Echo<<F as host::Flight>::Key>,
    <F as host::Flight>::Length,
    M,
    V,
    X,
>;

/// The registered ring keeps every pinned option value alive until teardown.
pub struct Engine<C: ring::Context> {
    pub(in crate::driver) ring: Ready<C::Token, C::Layout>,
    pub(in crate::driver) tuning: C::Tuning,
}

impl<C: ring::Context> engine::Buffer for Engine<C> {
    type Layout = C::Layout;
    type Token =
        <Backend as provided::Source>::Complete<<C::Layout as memory::raw::Receive>::Extent>;
    type Context = <Backend as provided::Source>::Context<C::Layout>;
    type Retained = ();
    type Arena<T> = native::raw::Arena<T>;
    type Root<'d, T>
        = native::raw::Root<'d, T>
    where
        T: 'd,
        Self::Retained: 'd;
}

impl<C, O, H: fd::AsFd> engine::Install<O, H> for Engine<C>
where
    C: ring::Context + Context<Native = Backend>,
    O: Into<<C::Inputs as request::Context>::Target>,
{
    type Error = <Ready<C::Token, C::Layout> as ready::Ready>::InstallError;

    fn install(&mut self, slot: O, handle: H) -> Result<(), Self::Error> {
        self.ring.install(
            <Backend as request::Source<C::Inputs>>::target(slot.into()),
            fd::AsFd::as_fd(&handle),
        )
    }
}

impl<C: ring::Context> ring::Backend<C> for Engine<C> {
    type Ring = Ready<C::Token, C::Layout>;

    fn new(ring: Self::Ring, tuning: C::Tuning) -> Self {
        Self { ring, tuning }
    }

    fn ring(&mut self) -> &mut Self::Ring {
        &mut self.ring
    }

    fn tuning(&mut self) -> &mut C::Tuning {
        &mut self.tuning
    }

    fn split(&mut self) -> (&mut Self::Ring, &mut C::Tuning) {
        (&mut self.ring, &mut self.tuning)
    }
}

impl<C> Admit<C> for Engine<C>
where
    C: ring::Context + Context<Native = Backend, Key = Key<C::Token>>,
{
    type Admission<'a>
        = sq::raw::Vacancy<'a, C::Token>
    where
        Self: 'a;

    fn try_admit(&mut self) -> Result<Self::Admission<'_>, Full> {
        self.ring.submission().try_one()
    }
}

impl<C> admit::Backend<C> for Engine<C>
where
    C: ring::Context + Context<Native = Backend, Key = Key<C::Token>>,
    C::Tuning: Progress<C::Token>,
{
    fn try_cancel<const FAMILY: u8>(
        &mut self,
        key: C::Key,
        pending: bool,
        slot: Option<&<C::Inputs as request::Context>::Target>,
    ) -> Result<admit::Cancelled, admit::Error<Infallible>> {
        if !pending {
            return Ok(admit::Cancelled::Completed);
        }
        let vacant = self
            .ring
            .submission()
            .try_one()
            .map_err(admit::Error::Full)?;
        if let Some(slot) = slot {
            let slot = <Backend as request::Source<C::Inputs>>::target(*slot);
            if let Some(stopped) = self.tuning.cancel_at(slot, Some(key)) {
                let index: <Identity<C> as token::Context>::Slot =
                    bounded::raw::U32::clamp(slot.index() as usize).into();
                let control = <C::Token as Codec>::Tuning::new(index);
                let target = C::Token::tuning(control);
                let complete = C::Token::cancel_tune(control);
                *stopped = true;
                vacant.cancel::<true>(target, complete);
                return Ok(admit::Cancelled::Submitted);
            }
        }
        vacant.cancel::<false>(C::Token::flight(key), C::Token::cancel_key(key));
        Ok(admit::Cancelled::Submitted)
    }
}

impl<C, S> engine::Cancel<S, <Backend as admit::Native>::Permit> for Engine<C>
where
    C: ring::Context,
    C::Tuning: Progress<C::Token>,
    S: Into<num::NonZero<u32>>,
    <C::Token as Codec>::Tuning: Tuning<Slot = S>,
{
    fn cancel(&mut self, _: &<Backend as admit::Native>::Permit, slot: S) -> Result<(), Full> {
        let vacancy = self.ring.submission().try_one()?;
        let target = <C::Token as Codec>::Tuning::new(slot);
        let index: num::NonZero<u32> = target.slot().into();
        let bytes = (index.get() - 1).to_le_bytes();
        let fixed = sq::Fixed::new([bytes[0], bytes[1], bytes[2]]);
        if let Some(stopped) = self.tuning.cancel_at(fixed, None) {
            *stopped = true;
        }
        vacancy.cancel::<true>(C::Token::tuning(target), C::Token::cancel_tune(target));
        Ok(())
    }
}

/// A queued retirement remains owned until the tuning terminal clears its state.
/// Cancellation replies may permit retries; only that retirement can request
/// them. Native close cannot recycle the slot before the terminal clears it.
impl<'d, C, V, const N: usize> table::Retire<'d, V> for Engine<C>
where
    C: ring::Context<Tuning = Table<Key<<C as ring::Context>::Token>, N>>
        + Context<Native = Backend>,
    V: View<
            Slot = <C::Inputs as request::Context>::Target,
            Close = <Identity<C> as host::Context>::Close<'d>,
            Retire = <Identity<C> as host::Context>::Retire<'d>,
        >,
    <Identity<C> as host::Context>::Close<'d>: Item<Slot = V::Slot, Flight = V::Flight>,
    <Identity<C> as host::Context>::Retire<'d>: Item<Slot = V::Slot, Flight = V::Flight>,
{
    type Output = iter::Empty<Infallible>;

    fn retire<'a>(
        &'a mut self,
        pending: Kind<V::Close, V::Retire>,
        view: V,
    ) -> task::Poll<Self::Output>
    where
        'd: 'a,
    {
        let slot = match &pending {
            Kind::Close(item) => item.slot(),
            Kind::Retire(item) => item.slot(),
        };
        let target = <Backend as request::Source<C::Inputs>>::target(slot);
        match self.tuning.retirement(target) {
            Retirement::Ready => {}
            Retirement::Pending => return task::Poll::Pending,
            Retirement::Cancel(chain) => {
                return match chain.try_submit(self.ring.submission()) {
                    Ok(()) | Err(Full) => task::Poll::Pending,
                };
            }
        }
        match pending {
            Kind::Close(item) => {
                let token = C::Token::close(<C::Token as Codec>::Close::new(&item));
                let entries = [
                    Backend::shutdown(target, C::Token::prepare()),
                    Backend::close(target, token),
                ];
                let ready = match self.ring.submission().prepare(&entries) {
                    Ok(ready) => ready,
                    Err(Full) => return task::Poll::Pending,
                };
                ready.push();
                view.submitted(item.submit());
            }
            Kind::Retire(item) => {
                let token = C::Token::close(<C::Token as Codec>::Close::retire(&item));
                let entry = Backend::close(target, token);
                let ready = match self.ring.submission().try_one() {
                    Ok(ready) => ready,
                    Err(Full) => return task::Poll::Pending,
                };
                submit::raw::Vacancy::prepare(ready, &entry).push();
                view.submitted(item.submit());
            }
        }
        task::Poll::Ready(iter::empty())
    }
}

impl<C: ring::Context> complete::Observe for Engine<C> {
    type Observation = C::Observation;
}

impl<C: ring::Context> Close for Engine<C> {
    type State = Closing<C>;

    fn try_close(self) -> Result<(), Self::State> {
        let Self { ring, tuning } = self;
        match ring.try_close() {
            Ok(()) => Ok(()),
            Err(ring) => Err(Closing::<C>::new(ring, tuning)),
        }
    }
}

impl<C: ring::Context> Shutdown for Engine<C> {
    type State = shutdown::Shutdown<C>;

    fn try_shutdown(self, context: <Self as engine::Buffer>::Context) -> Result<(), Self::State> {
        use dope_sys::probe::Stopped;

        use crate::driver::shutdown::Shutdown;

        let (context, ()) = Stopped::attach(context, self.try_close())?;
        context.try_close().map_err(Shutdown::Context)
    }
}

impl<C: ring::Context> Engine<C> {
    /// Accepted slots belong to the kernel; no local availability proof exists.
    pub const fn can_accept(&self) -> bool {
        false
    }
}

impl<C, const N: usize> Engine<C>
where
    C: ring::Context<Tuning = Table<Key<<C as ring::Context>::Token>, N>>
        + Context<Native = Backend, Key = Key<<C as ring::Context>::Token>>,
    <Identity<C> as token::Context>::Slot: From<Target<C>>,
{
    unsafe fn options<I, O>(
        &mut self,
        input: I,
        slot: Target<C>,
        (count, options): (Limit<N>, O),
        terminal: Option<addr::Addr<'_>>,
        retry: &mut bool,
    ) -> Result<C::Output, C::Error>
    where
        C: admit::raw::Flight<I>,
        <C as Context>::Key: for<'a> From<&'a C::Reserved>,
        O: option::Cursor,
    {
        let token = C::Token::tuning(<C::Token as Codec>::Tuning::new(
            <<Identity<C> as token::Context>::Slot as From<Target<C>>>::from(slot),
        ));
        let slot = <Backend as request::Source<C::Inputs>>::target(slot);
        let ready = match self.ring.submission().try_reserve(count) {
            Ok(ready) => ready,
            Err(full) => {
                *retry = true;
                return Err(full.into());
            }
        };
        // SAFETY: native capacity is held and no host free-list access intervenes.
        let reserved: C::Reserved = unsafe { C::front(input) }?.into();
        let terminal = match terminal {
            // SAFETY: the caller retains the address through the entire two-stage flight.
            Some(address) => Some(unsafe { crate::raw::Deferred::new(slot, address) }),
            None => None,
        };
        // SAFETY: the descriptor proves this native table slot remains admitted.
        let state = unsafe { self.tuning.admitted(slot) };
        // SAFETY: every scalar and deferred address remains pinned through terminal CQ.
        let values = unsafe {
            state.begin(
                <<C as Context>::Key as From<&C::Reserved>>::from(&reserved),
                count.count(),
                terminal,
            )
        };
        // SAFETY: count and cursor are the same admitted nonempty option set.
        unsafe { tuning::raw::Chain::submit(ready, values, options, slot, token) };
        Ok(reserved.into())
    }
}

impl<C, const N: usize> admit::raw::Socket<C, N> for Engine<C>
where
    C: ring::Context<Tuning = Table<Key<<C as ring::Context>::Token>, N>>
        + Context<Native = Backend, Key = Key<<C as ring::Context>::Token>>,
    <Identity<C> as token::Context>::Slot: From<Target<C>>,
{
    unsafe fn connect<I, O>(
        &mut self,
        input: I,
        slot: Target<C>,
        options: Option<(Limit<N>, O)>,
        address: addr::Addr<'_>,
        retry: &mut bool,
    ) -> Result<C::Output, C::Error>
    where
        C: admit::raw::Flight<I>,
        <C as Context>::Key: for<'a> From<&'a C::Reserved>,
        O: option::Cursor,
    {
        if let Some(options) = options {
            // SAFETY: the caller retains this descriptor, address and exact host flight.
            return unsafe { self.options(input, slot, options, Some(address), retry) };
        }
        // SAFETY: native admission does not touch the host's exclusively lent free list.
        let front = unsafe { C::front(input) }?;
        let permit = match self.try_admit() {
            Ok(permit) => permit,
            Err(full) => {
                *retry = true;
                return Err(full.into());
            }
        };
        let reserved: C::Reserved = front.into();
        let slot = <Backend as request::Source<C::Inputs>>::target(slot);
        // SAFETY: the caller keeps the descriptor and address live through terminal CQ.
        unsafe {
            admit::raw::Retain::<C>::connect(
                permit,
                slot,
                address,
                <<C as Context>::Key as From<&C::Reserved>>::from(&reserved),
            )
        };
        Ok(reserved.into())
    }

    unsafe fn tune<I, O, D, R, E>(
        &mut self,
        input: I,
        fd: D,
        slot: Target<C>,
        options: Option<(Limit<N>, O)>,
        retry: &mut bool,
    ) -> Result<R, E>
    where
        C: admit::raw::Flight<I>,
        <C as Context>::Key: for<'a> From<&'a C::Reserved>,
        O: option::Cursor,
        R: From<D> + From<(D, C::Output, <C::Native as admit::Native>::Permit)>,
        E: From<(D, C::Error)>,
    {
        let Some(options) = options else {
            return Ok(fd.into());
        };
        // SAFETY: the caller retains this descriptor and its typed host flight.
        match unsafe { self.options(input, slot, options, None, retry) } {
            Ok(flight) => Ok((fd, flight, ()).into()),
            Err(cause) => Err((fd, cause).into()),
        }
    }

    unsafe fn peer<I, D, R, E>(
        &mut self,
        input: I,
        fd: D,
        slot: Target<C>,
        retry: &mut bool,
    ) -> Result<R, E>
    where
        C: admit::raw::Flight<I>,
        <C as Context>::Key: for<'a> From<&'a C::Reserved>,
        R: From<(D, u32)> + From<(D, C::Output, <C::Native as admit::Native>::Permit)>,
        E: From<(D, C::Error)>,
    {
        let token = C::Token::tuning(<C::Token as Codec>::Tuning::new(
            <<Identity<C> as token::Context>::Slot as From<Target<C>>>::from(slot),
        ));
        let slot = <Backend as request::Source<C::Inputs>>::target(slot);
        let ready = match self.ring.submission().try_one() {
            Ok(ready) => ready,
            Err(full) => {
                *retry = true;
                return Err((fd, C::Error::from(full)).into());
            }
        };
        // SAFETY: no host operation runs between this loan and its reservation.
        let front = match unsafe { C::front(input) } {
            Ok(front) => front,
            Err(cause) => return Err((fd, cause).into()),
        };
        let reserved: C::Reserved = front.into();
        // SAFETY: the descriptor admits this pinned slot for the full native flight.
        let state = unsafe { self.tuning.admitted(slot) };
        // SAFETY: the same pinned state and host owner survive the terminal CQ.
        unsafe {
            state.peer(
                ready,
                slot,
                <<C as Context>::Key as From<&C::Reserved>>::from(&reserved),
                token,
            )
        };
        let flight: C::Output = reserved.into();
        Ok((fd, flight, ()).into())
    }
}

impl<C: ring::Context> engine::raw::Poll for Engine<C>
where
    C::Tuning: Progress<C::Token>,
{
    type Context = C;
    type Error = <Backend as Source>::Poll;

    unsafe fn wait<'a, Tag>(
        &'a mut self,
        quota: mem::raw::Shared<'_, Tag>,
        timeout: Option<time::Duration>,
        busy: bool,
    ) -> Result<(), Self::Error>
    where
        C: 'a,
    {
        drop(quota);
        if busy || self.tuning.has_pending() || timeout.is_some_and(|span| span.is_zero()) {
            self.ring.commit()
        } else {
            self.ring.try_wait(timeout)
        }
    }
}

impl<C: ring::Context> engine::raw::Register for Engine<C> {
    unsafe fn register(&mut self, source: register::Source<'_>) -> Result<(), register::Error> {
        let entry = <Backend as Control>::Poll::new(source, C::Token::shutdown());
        let vacancy = self
            .ring
            .submission()
            .try_one()
            .map_err(register::Error::Full)?;
        // SAFETY: the caller retains this exact descriptor through quiescence.
        // These rings have no SQPOLL; the next owned poll submits this entry.
        unsafe { submit::raw::Vacancy::borrow(vacancy, entry.entry()) }.push();
        Ok(())
    }
}

impl<C: ring::Context, E: memory::raw::Extent, N: Copy> memory::raw::Release<Selected<E, N>>
    for Engine<C>
{
    unsafe fn release(&mut self, buffer: Selected<E, N>) {
        // SAFETY: this engine retains the original ring and the caller's unique slot.
        unsafe { memory::raw::Release::release(self.ring.owner.storage_mut(), buffer) };
    }
}

impl<C: ring::Context> memory::raw::Release<u16> for Engine<C> {
    unsafe fn release(&mut self, bid: u16) {
        self.ring.owner.storage_mut().defer(Buffer(bid));
    }
}

impl<'d, C: ring::Context, T> memory::raw::Release<native::raw::Pending<'d, T>> for Engine<C> {
    unsafe fn release(&mut self, pending: native::raw::Pending<'d, T>) {
        // SAFETY: the caller consumes the unique pending slot from this engine's mapping.
        unsafe { memory::raw::Release::release(self, pending.into_index()) };
    }
}

impl<C, const OPTIONS: usize> Engine<C>
where
    C: ring::Context<Tuning = Table<NativeKey<C>, OPTIONS>>,
{
    pub fn dispatch<'d, 'p, Q, O, M, D, A, B, Tag, F, S, N, H, J>(
        mode: &mut M,
        quota: &mem::raw::Shared<'_, Tag>,
        work: M::Work,
        pending: &mut M::Pending<'p>,
        observer: &O,
    ) -> Result<
        (ControlFlow<M::Held, Drain>, ControlFlow<()>),
        Failure<<Backend as Source>::Poll, F::Fault>,
    >
    where
        'd: 'p,
        B: native::raw::Context + 'd,
        NativeSlot<C>: TryFrom<u32>,
        F: host::Flight<Key = NativeKey<C>, Fault = NativeFault<C, F, S, N, H, J>>,
        F::Observation: for<'a> From<&'a crate::Observed<C::Token>>,
        F::AcceptFailure: From<Errno>,
        F::SocketFailure: From<socket::Create>,
        S: From<native::raw::Index>,
        D: host::raw::Drain<Key = NativeKey<C>, Flight<'d> = F> + 'd,
        A: table::Slots<F, Index = NativeSlot<C>, Capacity = H> + AsRef<D::Driver<'d>>,
        A::Retirement: reclaim::Queue<Returned = NativeReturned<C>, Class = J>,
        D::Driver<'d>: buffer::Access<native::raw::Root<'d, B>, F::Exhausted, Capacity = N>,
        M: Mode<'d, Q, O, Event = event::raw::Completion<'d, F>>
            + engine::raw::Owner<'d, Self, D, A>,
    {
        unsafe { mode.parts() }.0.ring().acquire();
        let mut status = ControlFlow::Continue(());
        let result = {
            let mut budget = quota.lease_up_to::<event::raw::Completion<'d, F>>(quota.remaining());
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
                let mut input = MaybeUninit::uninit();
                let mut output = MaybeUninit::uninit();
                let event = {
                    let (backend, flights, fds, _, source, _) = unsafe { mode.parts() };
                    let Some(packet) =
                        Envelope::<'d, C, B, F>::next(slot::raw::Vacant::new(&mut input), backend)
                    else {
                        break Ok(ControlFlow::Continue(()));
                    };
                    take.commit();
                    let Some(mut packet) = packet else {
                        continue;
                    };
                    let packet = packet.get_mut();
                    let output = slot::raw::Vacant::new(&mut output);
                    let resolved = 'resolve: {
                        if let Err(fault) = packet.admit(&fds) {
                            break 'resolve Err(fault);
                        }
                        match packet.parts.token.decode() {
                            token::Decoded::Flight(key) => {
                                // SAFETY: this paired CQ result retains its original flow and custody.
                                let Some(flight) = (unsafe { flights.bind(key, fds.as_ref()) })
                                else {
                                    break 'resolve Err(packet.parts.unbound());
                                };
                                break 'resolve packet.resolve(flight, &fds, output);
                            }
                            token::Decoded::Framework(control) => match packet.parts.frame(control)
                            {
                                frame::Control::Shutdown => {
                                    if let Err(cause) = packet.parts.outcome.shutdown() {
                                        break 'resolve Err(packet.parts.reject(
                                            fault::Subject::Control(control.control()),
                                            fault::Violation::Outcome(cause),
                                        ));
                                    }
                                    *source = None;
                                    status = M::observed(observer);
                                    continue 'drain;
                                }
                                frame::Control::Tuning(tune) => {
                                    let slot: num::NonZero<u32> = tune.slot().into();
                                    let state = match backend
                                        .tuning()
                                        .complete(slot.get() - 1, &mut packet.parts.outcome)
                                    {
                                        Ok(Some(state)) => state,
                                        Ok(None) => continue 'drain,
                                        Err(missing) => {
                                            let cause = match missing {
                                                tuning::Missing::Slot => fault::Violation::Slot,
                                                tuning::Missing::Vacant => {
                                                    fault::Violation::Control
                                                }
                                            };
                                            break 'resolve Err(packet.parts.reject(
                                                fault::Subject::Control(control.control()),
                                                cause,
                                            ));
                                        }
                                    };
                                    break 'resolve packet.tuning(
                                        state,
                                        flights,
                                        &fds,
                                        control.control(),
                                        output,
                                    );
                                }
                                frame::Control::ClosePrep | frame::Control::Unknown => {
                                    break 'resolve Err(packet.parts.control(control));
                                }
                            },
                            token::Decoded::Close(returned) => {
                                match packet.returned(returned, &fds) {
                                    Ok(()) => continue 'drain,
                                    Err(error) => break 'resolve Err(error),
                                }
                            }
                            token::Decoded::CancelFlight(key) => {
                                match packet.cancel(backend.tuning(), host::Cancel::Flight(key)) {
                                    Ok(()) => continue 'drain,
                                    Err(error) => break 'resolve Err(error),
                                }
                            }
                            token::Decoded::CancelTuning(tune) => {
                                match packet.cancel(backend.tuning(), host::Cancel::Tuning(tune)) {
                                    Ok(()) => continue 'drain,
                                    Err(error) => break 'resolve Err(error),
                                }
                            }
                            token::Decoded::Invalid => break 'resolve Err(packet.parts.unbound()),
                        }
                    };
                    match resolved {
                        Ok(event) => event,
                        Err(cause) => {
                            if let Some(buffer) = packet.buffer.take() {
                                unsafe { memory::raw::Release::release(backend, buffer) };
                                fds.as_ref().release();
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
        let (backend, _, _, _, _, _) = unsafe { mode.parts() };
        let complete = backend.ring().refresh();
        backend.ring().flush();
        let events = match result {
            Ok(ControlFlow::Break(value)) => ControlFlow::Break(value),
            Ok(ControlFlow::Continue(())) => {
                let pending = complete.get() != 0
                    || <C::Tuning as Progress<C::Token>>::has_pending(backend.tuning());
                ControlFlow::Continue(if pending {
                    Drain::Pending
                } else {
                    Drain::Drained
                })
            }
            Err(fault) => {
                return Err(Failure::Completion(fault::Dispatch {
                    drain: Drain::Pending,
                    fault,
                }));
            }
        };
        Ok((events, status))
    }
}

impl<C: ring::Context> Engine<C>
where
    C::Tuning: Progress<C::Token>,
{
    pub fn commit<'d, O, D, A, Tag>(
        owner: &mut O,
        quota: mem::raw::Shared<'_, Tag>,
        retry: bool,
    ) -> Result<bool, <Backend as Source>::Poll>
    where
        O: engine::raw::Owner<'d, Self, D, A>,
        D: host::raw::Drain + 'd,
        A: AsRef<D::Driver<'d>>,
        D::Driver<'d>: engine::Pending,
    {
        // SAFETY: the owner retains this engine with its original descriptor domain.
        let (backend, _, fds, _, _, _) = unsafe { owner.parts() };
        drop(quota);
        let busy = retry || fds.as_ref().has_deferred() || backend.tuning.has_pending();
        backend.ring.commit()?;
        Ok(busy || !backend.ring.submission().is_empty())
    }
}

impl<C, const OPTIONS: usize> Engine<C>
where
    C: ring::Context<Tuning = Table<NativeKey<C>, OPTIONS>>,
{
    pub fn finish<
        'd,
        const STOP: bool,
        const RESUME: bool,
        O,
        D,
        A,
        B,
        F,
        S,
        N,
        H,
        J,
        P,
        K,
        M,
        T,
        V,
        X,
    >(
        owner: &mut O,
    ) -> Result<(), Cause<F::Fault, P>>
    where
        B: native::raw::Context + 'd,
        NativeSlot<C>: TryFrom<u32>,
        F: host::Flight<
                Key = NativeKey<C>,
                Fault = NativeFault<C, F, S, N, H, J>,
                Reported = NativeReport<F, P, K, M, T, V, X>,
            >,
        F::Observation: for<'a> From<&'a crate::Observed<C::Token>>,
        F::Fault: Copy,
        F::AcceptFailure: From<Errno>,
        F::SocketFailure: From<socket::Create>,
        S: From<native::raw::Index>,
        X: From<socket::Create>,
        P: From<<Backend as Source>::Poll>,
        D: host::raw::Drain<Key = NativeKey<C>, Flight<'d> = F, Reported = F::Reported> + 'd,
        A: table::Slots<F, Index = NativeSlot<C>, Capacity = H, Physical = T, Reclaimed = V>
            + AsRef<D::Driver<'d>>,
        A::Retirement: reclaim::Queue<Returned = NativeReturned<C>, Class = J>,
        D::Driver<'d>: buffer::Access<native::raw::Root<'d, B>, F::Exhausted, Capacity = N>,
        Self: table::Retire<'d, A::Retirement>,
        F::Reported:
            From<<<Self as table::Retire<'d, A::Retirement>>::Output as IntoIterator>::Item>,
        O: engine::raw::Owner<'d, Self, D, A>,
    {
        // SAFETY: the owner pairs this engine, flights, descriptor domain and receive loans.
        let (backend, flights, fds, report, source, pending) = unsafe { owner.parts() };
        if STOP {
            <C::Tuning as Progress<C::Token>>::cancel_all(&mut backend.tuning);
            backend
                .ring
                .submit()
                .map_err(|cause| Cause::File(cause.into()))?;
            backend
                .ring
                .cancel_all()
                .map_err(|cause| Cause::File(cause.into()))?;
            backend.drain::<RESUME, _, _, _, _, _, _, _, _, _, _, _, _, _, _, _>(
                flights, &fds, report, source, pending,
            )?;
            if !backend.tuning.is_quiescent() {
                return Err(Cause::Tuning);
            }
        }
        let view = fds.retirement();
        let mut queued = view.pending();
        if RESUME && !STOP {
            'retire: loop {
                table::Retire::drain(backend, view, queued, report);
                backend
                    .ring
                    .submit()
                    .map_err(|cause| Cause::File(cause.into()))?;
                loop {
                    backend.acquired::<RESUME, _, _, _, _, _, _, _, _, _, _, _, _, _, _, _>(
                        flights, &fds, report, source, pending,
                    )?;
                    let source = *source;
                    let (ring, tuning) = (&mut backend.ring, &mut backend.tuning);
                    let Some(vacancy) =
                        ring.try_idle().map_err(|cause| Cause::File(cause.into()))?
                    else {
                        continue;
                    };
                    if flights.is_pending() {
                        drop(vacancy);
                        ring.try_wait(None)
                            .map_err(|cause| Cause::File(cause.into()))?;
                        continue;
                    }
                    if view.has_inflight() {
                        drop(vacancy);
                        ring.try_wait(None)
                            .map_err(|cause| Cause::File(cause.into()))?;
                        queued = view.pending();
                        continue 'retire;
                    }
                    queued = view.pending();
                    if queued.is_some() {
                        drop(vacancy);
                        continue 'retire;
                    }
                    if !tuning.is_quiescent() {
                        return Err(Cause::Tuning);
                    }
                    if let Some(source) = source {
                        let entry = <Backend as Control>::Poll::new(source, C::Token::shutdown());
                        // SAFETY: the same generation retains the source through this idle vacancy.
                        unsafe { submit::raw::Vacancy::borrow(vacancy, entry.entry()) }.push();
                    }
                    return Ok(());
                }
            }
        }
        loop {
            table::Retire::drain(backend, view, queued, report);
            backend
                .ring
                .submit()
                .map_err(|cause| Cause::File(cause.into()))?;
            backend.drain::<RESUME, _, _, _, _, _, _, _, _, _, _, _, _, _, _, _>(
                flights, &fds, report, source, pending,
            )?;
            if view.has_inflight() {
                backend
                    .ring
                    .try_wait(None)
                    .map_err(|cause| Cause::File(cause.into()))?;
                queued = view.pending();
                continue;
            }
            queued = view.pending();
            if queued.is_none() {
                break;
            }
        }
        backend.ring.flush();
        if backend.tuning.is_quiescent() {
            Ok(())
        } else {
            Err(Cause::Tuning)
        }
    }

    fn acquired<'d, const RESUME: bool, D, A, B, F, R, S, N, H, J, P, K, M, T, V, X>(
        &mut self,
        flights: &'d D,
        fds: &A,
        report: &mut R,
        source: &mut Option<register::Source<'d>>,
        pending: &mut bool,
    ) -> Result<(), Cause<F::Fault, P>>
    where
        B: native::raw::Context + 'd,
        NativeSlot<C>: TryFrom<u32>,
        F: host::Flight<
                Key = NativeKey<C>,
                Fault = NativeFault<C, F, S, N, H, J>,
                Reported = NativeReport<F, P, K, M, T, V, X>,
            >,
        F::Observation: for<'a> From<&'a crate::Observed<C::Token>>,
        F::Fault: Copy,
        F::AcceptFailure: From<Errno>,
        F::SocketFailure: From<socket::Create>,
        S: From<native::raw::Index>,
        X: From<socket::Create>,
        P: From<<Backend as Source>::Poll>,
        D: host::raw::Drain<Key = NativeKey<C>, Flight<'d> = F> + 'd,
        A: table::Slots<F, Index = NativeSlot<C>, Capacity = H, Physical = T, Reclaimed = V>
            + AsRef<D::Driver<'d>>,
        A::Retirement: reclaim::Queue<Returned = NativeReturned<C>, Class = J>,
        D::Driver<'d>: buffer::Access<native::raw::Root<'d, B>, F::Exhausted, Capacity = N>,
        R: event::Report<Event = F::Reported>,
    {
        self.ring.acquire();
        loop {
            if let Err(cause) = self
                .completions::<RESUME, _, _, _, _, _, _, _, _, _, _, _, _, _, _, _>(
                    flights, fds, report, source, pending,
                )
            {
                self.ring.publish();
                return Err(Cause::Completion(cause));
            }
            if self.ring.refresh().get() == 0 {
                return Ok(());
            }
        }
    }

    fn drain<'d, const RESUME: bool, D, A, B, F, R, S, N, H, J, P, K, M, T, V, X>(
        &mut self,
        flights: &'d D,
        fds: &A,
        report: &mut R,
        source: &mut Option<register::Source<'d>>,
        pending: &mut bool,
    ) -> Result<(), Cause<F::Fault, P>>
    where
        B: native::raw::Context + 'd,
        NativeSlot<C>: TryFrom<u32>,
        F: host::Flight<
                Key = NativeKey<C>,
                Fault = NativeFault<C, F, S, N, H, J>,
                Reported = NativeReport<F, P, K, M, T, V, X>,
            >,
        F::Observation: for<'a> From<&'a crate::Observed<C::Token>>,
        F::Fault: Copy,
        F::AcceptFailure: From<Errno>,
        F::SocketFailure: From<socket::Create>,
        S: From<native::raw::Index>,
        X: From<socket::Create>,
        P: From<<Backend as Source>::Poll>,
        D: host::raw::Drain<Key = NativeKey<C>, Flight<'d> = F> + 'd,
        A: table::Slots<F, Index = NativeSlot<C>, Capacity = H, Physical = T, Reclaimed = V>
            + AsRef<D::Driver<'d>>,
        A::Retirement: reclaim::Queue<Returned = NativeReturned<C>, Class = J>,
        D::Driver<'d>: buffer::Access<native::raw::Root<'d, B>, F::Exhausted, Capacity = N>,
        R: event::Report<Event = F::Reported>,
    {
        loop {
            self.acquired::<RESUME, _, _, _, _, _, _, _, _, _, _, _, _, _, _, _>(
                flights, fds, report, source, pending,
            )?;
            match self
                .ring
                .advance()
                .map_err(|cause| Cause::File(cause.into()))?
            {
                enter::Progress::Entered => continue,
                enter::Progress::Idle => {
                    if !flights.is_pending() {
                        return Ok(());
                    }
                }
            }
            self.ring
                .try_wait(None)
                .map_err(|cause| Cause::File(cause.into()))?;
        }
    }

    fn completions<'d, const RESUME: bool, D, A, B, F, R, S, N, H, J, P, K, M, T, V, X>(
        &mut self,
        flights: &'d D,
        fds: &A,
        report: &mut R,
        source: &mut Option<register::Source<'d>>,
        pending: &mut bool,
    ) -> Result<(), F::Fault>
    where
        B: native::raw::Context + 'd,
        NativeSlot<C>: TryFrom<u32>,
        F: host::Flight<
                Key = NativeKey<C>,
                Fault = NativeFault<C, F, S, N, H, J>,
                Reported = NativeReport<F, P, K, M, T, V, X>,
            >,
        F::Observation: for<'a> From<&'a crate::Observed<C::Token>>,
        F::Fault: Copy,
        F::AcceptFailure: From<Errno>,
        F::SocketFailure: From<socket::Create>,
        S: From<native::raw::Index>,
        X: From<socket::Create>,
        D: host::raw::Drain<Key = NativeKey<C>, Flight<'d> = F> + 'd,
        A: table::Slots<F, Index = NativeSlot<C>, Capacity = H, Physical = T, Reclaimed = V>
            + AsRef<D::Driver<'d>>,
        A::Retirement: reclaim::Queue<Returned = NativeReturned<C>, Class = J>,
        D::Driver<'d>: buffer::Access<native::raw::Root<'d, B>, F::Exhausted, Capacity = N>,
        R: event::Report<Event = F::Reported>,
    {
        let mut first = None;
        loop {
            let mut storage = MaybeUninit::uninit();
            let mut packet =
                match Envelope::<'d, C, B, F>::next(slot::raw::Vacant::new(&mut storage), self) {
                    Some(Some(packet)) => packet,
                    Some(None) => continue,
                    None => break,
                };
            if let Err(cause) = packet
                .get_mut()
                .reclaim::<RESUME, _, _, _>(self, flights, fds, report, source, pending)
            {
                first.get_or_insert(cause);
                report.report(event::Reclaimed::Fault(cause));
            }
        }
        match first {
            Some(cause) => Err(cause),
            None => Ok(()),
        }
    }
}
