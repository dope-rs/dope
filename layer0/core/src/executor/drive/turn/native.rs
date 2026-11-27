use std::{mem::MaybeUninit, ops::ControlFlow};

use o3::mem::slot;

use crate::{
    driver::result::poll::{self, fault},
    executor::{
        Requested, Startup,
        drive::{
            self,
            turn::{modes::Mode, scope::Core},
        },
    },
    io,
};

#[cfg(target_os = "linux")]
impl<'turn, 'd, M: Mode<'d>, Report: io::Report> Core<'turn, 'd, M, Report> {
    pub(crate) fn dispatch_native<'p, Q, O>(
        &mut self,
        mut pending: M::Pending<'p>,
        observer: &O,
    ) -> Result<(ControlFlow<M::Held, poll::Drain>, ControlFlow<()>), drive::Error>
    where
        'd: 'p,
        O: Startup<Q>,
    {
        use crate::{
            driver::retained::flight,
            ring::cqe::{Envelope, Token as NativeToken, Tuning},
        };
        use dope_sys::{
            engine::ring::Backend as _,
            io::{reactor::complete::Outcome as _, socket::option::tuning},
            ring::ready::Complete as _,
            table::{
                token,
                token::host::Drain as _,
                token::{Codec as _, Tuning as _, frame, frame::Decode as _, host},
            },
        };

        let (reactor, work) = self.turn.split();
        let mut status = ControlFlow::Continue(());
        if let ControlFlow::Break(value) = M::replay(
            &mut self.mode,
            work.reborrow(),
            &mut *self.driver,
            &mut pending,
        ) {
            return Ok((ControlFlow::Break(value), status));
        }
        reactor.reclaim(&mut *self.driver);
        self.driver.local.backend.ring().acquire();
        let result = {
            let mut budget = reactor
                .quota
                .lease_up_to::<io::Event<'d>>(reactor.quota.remaining());
            if self.driver.pending
                && let Some(take) = budget.take()
            {
                take.commit();
                self.driver.pending = false;
                status = observer.observed(Requested::<Q>::new());
            }
            'drain: loop {
                let local = &mut self.driver.local;
                let Some(take) = budget.take() else {
                    break Ok(ControlFlow::Continue(()));
                };
                let mut packet = MaybeUninit::uninit();
                let Some(packet) = Envelope::next(slot::Vacant::new(&mut packet), local) else {
                    break Ok(ControlFlow::Continue(()));
                };
                take.commit();
                let Some(mut packet) = packet else {
                    continue;
                };
                let packet = packet.get_mut();
                let mut storage = MaybeUninit::uninit();
                let output = slot::Vacant::new(&mut storage);
                let resolved = 'resolve: {
                    if let Err(fault) = packet.admit(local) {
                        break 'resolve Err(fault);
                    }
                    match packet.parts.token.decode() {
                        token::Decoded::Flight(key) => {
                            let drain = flight::Drain::new(local.flights, local.driver);
                            let Some(flight) = drain.bind(key) else {
                                break 'resolve Err(packet.unbound());
                            };
                            break 'resolve packet.resolve(flight, output);
                        }
                        token::Decoded::Framework(control) => match packet.frame(control) {
                            frame::Control::Shutdown => {
                                if let Err(cause) = packet.parts.outcome.shutdown() {
                                    break 'resolve Err(packet.reject(
                                        fault::Subject::Control(control.control()),
                                        fault::Violation::Outcome(cause),
                                    ));
                                }
                                self.driver.source = None;
                                status = observer.observed(Requested::<Q>::new());
                                continue 'drain;
                            }
                            frame::Control::Tuning(tune) => {
                                let state = match local
                                    .backend
                                    .tuning()
                                    .complete(tune.slot().raw(), &mut packet.parts.outcome)
                                {
                                    Ok(Some(state)) => state,
                                    Ok(None) => continue 'drain,
                                    Err(missing) => {
                                        let cause = match missing {
                                            tuning::Missing::Slot => fault::Violation::Slot,
                                            tuning::Missing::Vacant => fault::Violation::Control,
                                        };
                                        break 'resolve Err(packet.reject(
                                            fault::Subject::Control(control.control()),
                                            cause,
                                        ));
                                    }
                                };
                                let flights = flight::Drain::new(local.flights, local.driver);
                                break 'resolve packet.tuning(
                                    state,
                                    flights,
                                    control.control(),
                                    output,
                                );
                            }
                            frame::Control::ClosePrep | frame::Control::Unknown => {
                                break 'resolve Err(packet.control(control));
                            }
                        },
                        token::Decoded::Close(returned) => match packet.returned(returned, local) {
                            Ok(()) => continue 'drain,
                            Err(error) => break 'resolve Err(error),
                        },
                        token::Decoded::CancelFlight(key) => {
                            match packet.cancel(local.backend.tuning(), host::Cancel::Flight(key)) {
                                Ok(()) => continue 'drain,
                                Err(error) => break 'resolve Err(error),
                            }
                        }
                        token::Decoded::CancelTuning(tune) => match packet
                            .cancel(local.backend.tuning(), host::Cancel::Tuning(tune))
                        {
                            Ok(()) => continue 'drain,
                            Err(error) => break 'resolve Err(error),
                        },
                        token::Decoded::Invalid => break 'resolve Err(packet.unbound()),
                    }
                };
                let event = match resolved {
                    Ok(event) => event,
                    Err(cause) => {
                        if let Some(buffer) = packet.buffer.take() {
                            buffer.release(local);
                        }
                        break Err(cause);
                    }
                };
                if let ControlFlow::Break(value) = M::emit(
                    &mut self.mode,
                    event,
                    work.reborrow(),
                    &mut *self.driver,
                    &mut pending,
                ) {
                    break Ok(ControlFlow::Break(value));
                }
            }
        };
        let backend = &mut *self.driver.local.backend;
        let complete = backend.ring().refresh();
        backend.ring().flush();
        let events = match result {
            Ok(ControlFlow::Break(value)) => ControlFlow::Break(value),
            Ok(ControlFlow::Continue(())) => {
                let pending = complete.get() != 0
                    || <Tuning as dope_uring::Progress<NativeToken>>::has_pending(backend.tuning());
                ControlFlow::Continue(if pending {
                    poll::Drain::Pending
                } else {
                    poll::Drain::Drained
                })
            }
            Err(cause) => return Err(fault::Dispatch::new(poll::Drain::Pending, cause).into()),
        };
        Ok((events, status))
    }
}

#[cfg(target_os = "macos")]
impl<'turn, 'd, M: Mode<'d>, Report: io::Report> Core<'turn, 'd, M, Report> {
    pub(crate) fn dispatch_native<'p, Q, O>(
        &mut self,
        mut pending: M::Pending<'p>,
        observer: &O,
    ) -> Result<(ControlFlow<M::Held, poll::Drain>, ControlFlow<()>), drive::Error>
    where
        'd: 'p,
        O: Startup<Q>,
    {
        use crate::{
            Backend,
            driver::{life::native::host::Trace, receive::tokens, retained::flight, route::kind},
            io::{
                event::net::{connect, recv::Completion as Recv},
                outputs, recv,
            },
            poll as completion,
        };
        use dope_kqueue::{Completion, Event, Keyed};
        use dope_sys::{
            io::reactor::{
                complete::{Capture as _, Dequeued},
                ready::{self, Backend as _},
            },
            probe::Stopped,
            table::token::host::Drain as _,
        };

        let (reactor, work) = self.turn.split();
        let mut status = ControlFlow::Continue(());
        if let ControlFlow::Break(value) = M::replay(
            &mut self.mode,
            work.reborrow(),
            &mut *self.driver,
            &mut pending,
        ) {
            return Ok((ControlFlow::Break(value), status));
        }
        reactor.reclaim(&mut *self.driver);
        let quota = &reactor.quota;
        self.driver
            .local
            .backend
            .check()
            .map_err(poll::Error::from_backend)?;
        let cursor = if quota.remaining() == 0 {
            0
        } else {
            self.driver.local.backend.cursor()
        };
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
                        let mut budget = quota.lease_up_to::<io::Event<'d>>(quota.remaining());
                        // SAFETY: this same Local retains native storage through the turn.
                        resume = unsafe {
                            ready::raw::Poll::resume(&mut *self.driver.local.backend, &mut budget)
                        }
                        .map_err(poll::Error::from_backend)?
                        .is_continue();
                        if !resume {
                            before = before.saturating_sub(1);
                        }
                    }
                    continue;
                }
                if lane == 1 {
                    let remaining = quota.remaining();
                    let done = if step < 4 {
                        step = step.wrapping_add(1);
                        remaining
                    } else {
                        0
                    };
                    let backend = &mut *self.driver.local.backend;
                    if kernel || backend.has_changes() {
                        // SAFETY: registered files and completion storage remain in this Local.
                        kernel = unsafe {
                            backend.poll(quota, Some(std::time::Duration::ZERO), remaining, done)
                        }
                        .map_err(poll::Error::from_backend)?;
                    }
                    continue;
                }
                if lane == 2 {
                    if kernel {
                        // SAFETY: registered files and completion storage remain in this Local.
                        kernel = unsafe {
                            self.driver.local.backend.poll(
                                quota,
                                Some(std::time::Duration::ZERO),
                                0,
                                quota.remaining(),
                            )
                        }
                        .map_err(poll::Error::from_backend)?;
                    }
                    continue;
                }
                let available = quota.remaining();
                let drained = {
                    let mut budget = quota.lease_up_to::<io::Event<'d>>(quota.remaining());
                    if self.driver.pending
                        && let Some(take) = budget.take()
                    {
                        take.commit();
                        self.driver.pending = false;
                        status = observer.observed(Requested::<Q>::new());
                    }
                    'drain: loop {
                        let mut root =
                            crate::driver::life::native::resolver::Resolver::new(&mut *self.driver);
                        let Some(take) = budget.take() else {
                            break Ok(ControlFlow::Continue(()));
                        };
                        let Some(entry) = root.lifecycle.local.backend.next() else {
                            break Ok(ControlFlow::Continue(()));
                        };
                        take.commit();
                        let mut storage = MaybeUninit::uninit();
                        let output = slot::Vacant::new(&mut storage);
                        let resolved = 'resolve: {
                            let Keyed { ud: key, state } = match entry {
                                entry @ Dequeued::Reclaim(_) => {
                                    match completion::reclaim(&mut root, entry) {
                                        Ok(()) => continue 'drain,
                                        Err(error) => break 'drain Err(error),
                                    }
                                }
                                Dequeued::Emit(Event(Some(keyed))) => keyed,
                                Dequeued::Emit(Event(None)) => {
                                    root.lifecycle.source = None;
                                    status = observer.observed(Requested::<Q>::new());
                                    continue 'drain;
                                }
                            };
                            let drain = flight::Drain::new(
                                root.lifecycle.local.flights,
                                root.lifecycle.local.driver,
                            );
                            let bound = match drain.bind(key) {
                                Some(bound) => bound,
                                None => match completion::dispose(&mut root, key, state, Ok(())) {
                                    Ok(()) => continue 'drain,
                                    Err(error) => break 'resolve Err(error),
                                },
                            };
                            match state {
                                Completion::AcceptSuccess { accepted, flow } => {
                                    let bound =
                                        match flight::Complete::<kind::Accept>::try_from(bound) {
                                            Ok(bound) => bound,
                                            Err(cause) => {
                                                let failure = completion::mismatched(key, cause);
                                                match completion::dispose(
                                                    &mut root,
                                                    key,
                                                    Completion::AcceptSuccess { accepted, flow },
                                                    Err(failure),
                                                ) {
                                                    Ok(()) => continue 'drain,
                                                    Err(error) => break 'resolve Err(error),
                                                }
                                            }
                                        };
                                    let driver = bound.driver();
                                    break 'resolve Ok(output.insert(outputs::accepted(
                                        bound.settle(flow),
                                        accepted,
                                        flow,
                                        driver,
                                    )));
                                }
                                Completion::AcceptFailure { failure, flow } => {
                                    let bound =
                                        match flight::Complete::<kind::Accept>::try_from(bound) {
                                            Ok(bound) => bound,
                                            Err(cause) => {
                                                let fault = completion::mismatched(key, cause);
                                                match completion::dispose(
                                                    &mut root,
                                                    key,
                                                    Completion::AcceptFailure { failure, flow },
                                                    Err(fault),
                                                ) {
                                                    Ok(()) => continue 'drain,
                                                    Err(error) => break 'resolve Err(error),
                                                }
                                            }
                                        };
                                    break 'resolve Ok(output.insert(outputs::accept_error(
                                        bound.settle(flow),
                                        failure,
                                        flow,
                                    )));
                                }
                                Completion::RecvData { flow, buffer } => {
                                    let bound =
                                        match flight::Complete::<kind::Recv>::try_from(bound) {
                                            Ok(bound) => bound,
                                            Err(cause) => {
                                                let failure = completion::mismatched(key, cause);
                                                match completion::dispose(
                                                    &mut root,
                                                    key,
                                                    Completion::RecvData { flow, buffer },
                                                    Err(failure),
                                                ) {
                                                    Ok(()) => continue 'drain,
                                                    Err(error) => break 'resolve Err(error),
                                                }
                                            }
                                        };
                                    let driver = root.lifecycle.local.driver;
                                    let buffer = tokens::Token::received(buffer, driver);
                                    let vacant = match driver.owners().try_vacant() {
                                        Ok(vacant) => vacant,
                                        Err(full) => {
                                            let len = buffer.len();
                                            break 'resolve Err(Stopped {
                                                state: Some(buffer),
                                                cause: fault::Fault {
                                                    observation: fault::Observation::new(
                                                        Trace::<Backend>::receive(
                                                            fault::Echo::new(key),
                                                            len,
                                                            flow,
                                                        )
                                                        .into(),
                                                    ),
                                                    subject: fault::Subject::Target(
                                                        bound.complete().into_token(),
                                                    ),
                                                    violation: fault::Violation::Provided(full),
                                                },
                                            });
                                        }
                                    };
                                    break 'resolve Ok(output.insert(io::Event::from(
                                        io::event::Kind::RecvData(Recv::new(
                                            bound.settle(flow),
                                            flow,
                                            recv::Lease::new(buffer.bind(vacant)),
                                        )),
                                    )));
                                }
                                Completion::RecvControl { result, flow } => {
                                    let bound =
                                        match flight::Complete::<kind::Recv>::try_from(bound) {
                                            Ok(bound) => bound,
                                            Err(cause) => {
                                                let failure = completion::mismatched(key, cause);
                                                match completion::dispose(
                                                    &mut root,
                                                    key,
                                                    Completion::RecvControl { result, flow },
                                                    Err(failure),
                                                ) {
                                                    Ok(()) => continue 'drain,
                                                    Err(error) => break 'resolve Err(error),
                                                }
                                            }
                                        };
                                    let driver = bound.driver();
                                    break 'resolve Ok(output.insert(Recv::control(
                                        bound.settle(flow),
                                        result,
                                        flow,
                                        driver,
                                    )));
                                }
                                Completion::Send { result } => {
                                    let observed = bound.kind();
                                    match kind::Shape::from(observed) {
                                        kind::Shape::Send(proof) => {
                                            break 'resolve Ok(output.insert(outputs::sent(
                                                bound.bind(proof).complete(),
                                                result,
                                            )));
                                        }
                                        kind::Shape::SendOwned(proof) => {
                                            break 'resolve Ok(output.insert(
                                                io::event::Kind::SendOwned(
                                                    bound.bind(proof).owned(result),
                                                )
                                                .into(),
                                            ));
                                        }
                                        _ => {
                                            let failure = completion::mismatched(
                                                key,
                                                completion::Mismatch {
                                                    bound,
                                                    expected: kind::Native::Send,
                                                    observed,
                                                },
                                            );
                                            match completion::dispose(
                                                &mut root,
                                                key,
                                                Completion::Send { result },
                                                Err(failure),
                                            ) {
                                                Ok(()) => continue 'drain,
                                                Err(error) => break 'resolve Err(error),
                                            }
                                        }
                                    }
                                }
                                Completion::Connect { result } => {
                                    let bound =
                                        match flight::Complete::<kind::Connect>::try_from(bound) {
                                            Ok(bound) => bound,
                                            Err(cause) => {
                                                let failure = completion::mismatched(key, cause);
                                                match completion::dispose(
                                                    &mut root,
                                                    key,
                                                    Completion::Connect { result },
                                                    Err(failure),
                                                ) {
                                                    Ok(()) => continue 'drain,
                                                    Err(error) => break 'resolve Err(error),
                                                }
                                            }
                                        };
                                    break 'resolve Ok(output.insert(outputs::connected(
                                        bound.complete(),
                                        result.map_err(connect::Error::Connect),
                                    )));
                                }
                                Completion::Create { slot, result } => {
                                    let bound =
                                        match flight::Complete::<kind::Socket>::try_from(bound) {
                                            Ok(bound) => bound,
                                            Err(cause) => {
                                                let failure = completion::mismatched(key, cause);
                                                match completion::dispose(
                                                    &mut root,
                                                    key,
                                                    Completion::Create { slot, result },
                                                    Err(failure),
                                                ) {
                                                    Ok(()) => continue 'drain,
                                                    Err(error) => break 'resolve Err(error),
                                                }
                                            }
                                        };
                                    let target = bound.complete();
                                    break 'resolve completion::created(
                                        &mut root, key, target, slot, result, output,
                                    );
                                }
                                Completion::Open { result } => {
                                    let bound =
                                        match flight::Complete::<kind::Open>::try_from(bound) {
                                            Ok(bound) => bound,
                                            Err(cause) => {
                                                let failure = completion::mismatched(key, cause);
                                                match completion::dispose(
                                                    &mut root,
                                                    key,
                                                    Completion::Open { result },
                                                    Err(failure),
                                                ) {
                                                    Ok(()) => continue 'drain,
                                                    Err(error) => break 'resolve Err(error),
                                                }
                                            }
                                        };
                                    let target = bound.complete();
                                    break 'resolve Ok(output.insert(match result {
                                        Ok(fd) => outputs::opened(target, fd),
                                        Err(errno) => outputs::open_failed(target, errno),
                                    }));
                                }
                                Completion::Write { result } => {
                                    let bound =
                                        match flight::Complete::<kind::Write>::try_from(bound) {
                                            Ok(bound) => bound,
                                            Err(cause) => {
                                                let failure = completion::mismatched(key, cause);
                                                match completion::dispose(
                                                    &mut root,
                                                    key,
                                                    Completion::Write { result },
                                                    Err(failure),
                                                ) {
                                                    Ok(()) => continue 'drain,
                                                    Err(error) => break 'resolve Err(error),
                                                }
                                            }
                                        };
                                    break 'resolve Ok(
                                        output.insert(outputs::written(bound.complete(), result))
                                    );
                                }
                                Completion::Read { result } => {
                                    let bound =
                                        match flight::Complete::<kind::Read>::try_from(bound) {
                                            Ok(bound) => bound,
                                            Err(cause) => {
                                                let failure = completion::mismatched(key, cause);
                                                match completion::dispose(
                                                    &mut root,
                                                    key,
                                                    Completion::Read { result },
                                                    Err(failure),
                                                ) {
                                                    Ok(()) => continue 'drain,
                                                    Err(error) => break 'resolve Err(error),
                                                }
                                            }
                                        };
                                    break 'resolve Ok(
                                        output.insert(outputs::read(bound.complete(), result))
                                    );
                                }
                                Completion::Sync { result } => {
                                    let bound =
                                        match flight::Complete::<kind::Sync>::try_from(bound) {
                                            Ok(bound) => bound,
                                            Err(cause) => {
                                                let failure = completion::mismatched(key, cause);
                                                match completion::dispose(
                                                    &mut root,
                                                    key,
                                                    Completion::Sync { result },
                                                    Err(failure),
                                                ) {
                                                    Ok(()) => continue 'drain,
                                                    Err(error) => break 'resolve Err(error),
                                                }
                                            }
                                        };
                                    break 'resolve Ok(
                                        output.insert(outputs::synced(bound.complete(), result))
                                    );
                                }
                            }
                        };
                        let event = match resolved {
                            Ok(event) => event,
                            Err(Stopped { state, cause }) => {
                                if let Some(buffer) = state {
                                    buffer.release(&mut root.lifecycle.local);
                                }
                                break Err(cause);
                            }
                        };
                        if let ControlFlow::Break(value) = M::emit(
                            &mut self.mode,
                            event,
                            work.reborrow(),
                            &mut *self.driver,
                            &mut pending,
                        ) {
                            break Ok(ControlFlow::Break(value));
                        }
                    }
                };
                match drained {
                    Ok(ControlFlow::Continue(())) => resume |= quota.remaining() < available,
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
        let backend = &mut *self.driver.local.backend;
        let more = backend.has_pending() || backend.can_resume() || backend.has_changes();
        let state = if more {
            poll::Drain::Pending
        } else {
            poll::Drain::Drained
        };
        match result {
            Ok(()) => Ok((ControlFlow::Continue(state), status)),
            Err(cause) => Err(fault::Dispatch::new(state, cause).into()),
        }
    }
}
