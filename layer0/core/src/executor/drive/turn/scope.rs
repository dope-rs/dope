use std::{
    mem::{self, MaybeUninit},
    ops::ControlFlow,
    time,
};

use o3::mem::slot;

use crate::{
    driver::{
        self, life,
        result::{poll, poll::fault},
        schedule::{self, clock, state},
    },
    executor::{
        self,
        drive::{
            self,
            clock::{Input, Time, Wall},
            turn::modes,
        },
        raw::Plan as _,
    },
    io,
};

pub(crate) struct Boot<'run, 'd, Report> {
    driver: &'run mut life::Lifecycle<'d, Report>,
    schedule: &'run mut state::Core<'d>,
}

pub struct Core<'turn, 'd, M, Report> {
    pub(crate) driver: &'turn mut life::Lifecycle<'d, Report>,
    pub(crate) turn: state::Guard<'turn, 'd>,
    pub(crate) mode: M,
}

impl<'run, 'd, Report: crate::io::Report> Boot<'run, 'd, Report> {
    pub(crate) fn try_new<Q>(
        core: &'run mut life::Core<'_, 'd, Q, Report>,
    ) -> Result<Self, life::Busy> {
        if core.pending.is_some() {
            return Err(life::Busy);
        }
        core.try_boot()?;
        let (_, driver, schedule) = core.split();
        Ok(Self { driver, schedule })
    }

    pub(crate) fn driver_ref(&self) -> driver::Reference<'d> {
        self.driver.driver_ref()
    }

    pub(crate) fn begin(&mut self, tick: clock::Sample) -> Core<'_, 'd, modes::Boot, Report> {
        Core {
            driver: &mut *self.driver,
            turn: self.schedule.begin_at(tick),
            mode: modes::Boot,
        }
    }
}

impl<'d, M, Report: crate::io::Report> Core<'_, 'd, M, Report> {
    pub(crate) fn dispatch<'p, Q, O>(
        &mut self,
        mut pending: M::Pending<'p>,
        observer: &O,
    ) -> Result<(ControlFlow<M::Held, poll::Drain>, ControlFlow<()>), drive::Error>
    where
        'd: 'p,
        M: modes::Mode<'d>,
        O: executor::Startup<Q>,
    {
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

        #[cfg(target_os = "linux")]
        {
            use crate::{
                Backend,
                driver::{life::native::host::Host, retained::flight},
                ring::cqe::Envelope,
            };
            use dope_sys::{
                engine::ring::{Backend as _, Context},
                io::{reactor::complete::Outcome as _, socket::option::tuning},
                ring::ready::Complete as _,
                table::{
                    token,
                    token::host::Drain as _,
                    token::{Codec as _, Tuning as _, frame, frame::Decode as _, host},
                },
            };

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
                    status = observer.observed(executor::Requested::<Q>::new());
                }
                'drain: loop {
                    let local = &mut self.driver.local;
                    let Some(take) = budget.take() else {
                        break Ok(ControlFlow::Continue(()));
                    };
                    let mut packet = MaybeUninit::uninit();
                    let Some(packet) = Envelope::next(slot::raw::Vacant::new(&mut packet), local)
                    else {
                        break Ok(ControlFlow::Continue(()));
                    };
                    take.commit();
                    let Some(mut packet) = packet else {
                        continue;
                    };
                    let packet = packet.get_mut();
                    let mut storage = MaybeUninit::uninit();
                    let output = slot::raw::Vacant::new(&mut storage);
                    let resolved = 'resolve: {
                        if let Err(fault) = packet.admit(local) {
                            break 'resolve Err(fault);
                        }
                        match packet.parts.token.decode() {
                            token::Decoded::Flight(key) => {
                                let drain = flight::Drain::new(local.flights, local.driver);
                                let Some(flight) = drain.bind(key) else {
                                    break 'resolve Err(packet.parts.unbound());
                                };
                                break 'resolve packet.resolve(flight, output);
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
                                    self.driver.source = None;
                                    status = observer.observed(executor::Requested::<Q>::new());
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
                                    let flights = flight::Drain::new(local.flights, local.driver);
                                    break 'resolve packet.tuning(
                                        state,
                                        flights,
                                        control.control(),
                                        output,
                                    );
                                }
                                frame::Control::ClosePrep | frame::Control::Unknown => {
                                    break 'resolve Err(packet.parts.control(control));
                                }
                            },
                            token::Decoded::Close(returned) => {
                                match packet.returned(returned, local) {
                                    Ok(()) => continue 'drain,
                                    Err(error) => break 'resolve Err(error),
                                }
                            }
                            token::Decoded::CancelFlight(key) => {
                                match packet
                                    .cancel(local.backend.tuning(), host::Cancel::Flight(key))
                                {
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
                            token::Decoded::Invalid => break 'resolve Err(packet.parts.unbound()),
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
                        || dope_uring::Progress::<<Host<Backend> as Context>::Token>::has_pending(
                            backend.tuning(),
                        );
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
        #[cfg(target_os = "macos")]
        {
            use crate::{
                Backend,
                driver::{
                    life::native::host::Trace, receive::tokens, retained::flight, route::kind,
                },
                io::{
                    event::{
                        self,
                        net::{connect, recv},
                    },
                    outputs,
                    recv::Lease,
                },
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
                                ready::raw::Poll::resume(
                                    &mut *self.driver.local.backend,
                                    &mut budget,
                                )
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
                        let left = quota.remaining();
                        let done = if step < 4 {
                            step = step.wrapping_add(1);
                            left
                        } else {
                            0
                        };
                        let backend = &mut *self.driver.local.backend;
                        if kernel || backend.has_changes() {
                            // SAFETY: registered files and completion storage remain in this Local.
                            kernel = unsafe {
                                backend.poll(quota, Some(time::Duration::ZERO), left, done)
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
                                    Some(time::Duration::ZERO),
                                    0,
                                    quota.remaining(),
                                )
                            }
                            .map_err(poll::Error::from_backend)?;
                        }
                        continue;
                    }
                    let start = quota.remaining();
                    let drained = {
                        let mut budget = quota.lease_up_to::<io::Event<'d>>(quota.remaining());
                        if self.driver.pending
                            && let Some(take) = budget.take()
                        {
                            take.commit();
                            self.driver.pending = false;
                            status = observer.observed(executor::Requested::<Q>::new());
                        }
                        'drain: loop {
                            let root = &mut *self.driver;
                            let Some(take) = budget.take() else {
                                break Ok(ControlFlow::Continue(()));
                            };
                            let Some(entry) = root.local.backend.next() else {
                                break Ok(ControlFlow::Continue(()));
                            };
                            take.commit();
                            let mut storage = MaybeUninit::uninit();
                            let output = slot::raw::Vacant::new(&mut storage);
                            let resolved = 'resolve: {
                                let Keyed { ud: key, state } = match entry {
                                    entry @ Dequeued::Reclaim(_) => {
                                        match crate::poll::reclaim(&mut *root, entry) {
                                            Ok(()) => continue 'drain,
                                            Err(error) => break 'drain Err(error),
                                        }
                                    }
                                    Dequeued::Emit(Event(Some(keyed))) => keyed,
                                    Dequeued::Emit(Event(None)) => {
                                        root.source = None;
                                        status = observer.observed(executor::Requested::<Q>::new());
                                        continue 'drain;
                                    }
                                };
                                let drain =
                                    flight::Drain::new(root.local.flights, root.local.driver);
                                let bound = match drain.bind(key) {
                                    Some(bound) => bound,
                                    None => {
                                        match crate::poll::dispose(&mut *root, key, state, Ok(())) {
                                            Ok(()) => continue 'drain,
                                            Err(error) => break 'resolve Err(error),
                                        }
                                    }
                                };
                                match state {
                                    Completion::AcceptSuccess { accepted, flow } => {
                                        let bound =
                                            match flight::Complete::<kind::Accept>::try_from(bound)
                                            {
                                                Ok(bound) => bound,
                                                Err(cause) => {
                                                    let failure =
                                                        crate::poll::mismatched(key, cause);
                                                    match crate::poll::dispose(
                                                        &mut *root,
                                                        key,
                                                        Completion::AcceptSuccess {
                                                            accepted,
                                                            flow,
                                                        },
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
                                            match flight::Complete::<kind::Accept>::try_from(bound)
                                            {
                                                Ok(bound) => bound,
                                                Err(cause) => {
                                                    let fault = crate::poll::mismatched(key, cause);
                                                    match crate::poll::dispose(
                                                        &mut *root,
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
                                                    let failure =
                                                        crate::poll::mismatched(key, cause);
                                                    match crate::poll::dispose(
                                                        &mut *root,
                                                        key,
                                                        Completion::RecvData { flow, buffer },
                                                        Err(failure),
                                                    ) {
                                                        Ok(()) => continue 'drain,
                                                        Err(error) => break 'resolve Err(error),
                                                    }
                                                }
                                            };
                                        let driver = root.local.driver;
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
                                            event::Kind::RecvData(recv::Completion::new(
                                                bound.settle(flow),
                                                flow,
                                                Lease::new(buffer.bind(vacant)),
                                            )),
                                        )));
                                    }
                                    Completion::RecvControl { result, flow } => {
                                        let bound =
                                            match flight::Complete::<kind::Recv>::try_from(bound) {
                                                Ok(bound) => bound,
                                                Err(cause) => {
                                                    let failure =
                                                        crate::poll::mismatched(key, cause);
                                                    match crate::poll::dispose(
                                                        &mut *root,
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
                                        break 'resolve Ok(output.insert(
                                            recv::Completion::control(
                                                bound.settle(flow),
                                                result,
                                                flow,
                                                driver,
                                            ),
                                        ));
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
                                                    event::Kind::SendOwned(
                                                        bound.bind(proof).owned(result),
                                                    )
                                                    .into(),
                                                ));
                                            }
                                            _ => {
                                                let failure = crate::poll::mismatched(
                                                    key,
                                                    crate::poll::Mismatch {
                                                        bound,
                                                        expected: kind::Native::Send,
                                                        observed,
                                                    },
                                                );
                                                match crate::poll::dispose(
                                                    &mut *root,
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
                                            match flight::Complete::<kind::Connect>::try_from(bound)
                                            {
                                                Ok(bound) => bound,
                                                Err(cause) => {
                                                    let failure =
                                                        crate::poll::mismatched(key, cause);
                                                    match crate::poll::dispose(
                                                        &mut *root,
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
                                            match flight::Complete::<kind::Socket>::try_from(bound)
                                            {
                                                Ok(bound) => bound,
                                                Err(cause) => {
                                                    let failure =
                                                        crate::poll::mismatched(key, cause);
                                                    match crate::poll::dispose(
                                                        &mut *root,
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
                                        break 'resolve crate::poll::created(
                                            &mut *root, key, target, slot, result, output,
                                        );
                                    }
                                    Completion::Open { result } => {
                                        let bound =
                                            match flight::Complete::<kind::Open>::try_from(bound) {
                                                Ok(bound) => bound,
                                                Err(cause) => {
                                                    let failure =
                                                        crate::poll::mismatched(key, cause);
                                                    match crate::poll::dispose(
                                                        &mut *root,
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
                                        let bound = match flight::Complete::<kind::Write>::try_from(
                                            bound,
                                        ) {
                                            Ok(bound) => bound,
                                            Err(cause) => {
                                                let failure = crate::poll::mismatched(key, cause);
                                                match crate::poll::dispose(
                                                    &mut *root,
                                                    key,
                                                    Completion::Write { result },
                                                    Err(failure),
                                                ) {
                                                    Ok(()) => continue 'drain,
                                                    Err(error) => break 'resolve Err(error),
                                                }
                                            }
                                        };
                                        break 'resolve Ok(output
                                            .insert(outputs::written(bound.complete(), result)));
                                    }
                                    Completion::Read { result } => {
                                        let bound =
                                            match flight::Complete::<kind::Read>::try_from(bound) {
                                                Ok(bound) => bound,
                                                Err(cause) => {
                                                    let failure =
                                                        crate::poll::mismatched(key, cause);
                                                    match crate::poll::dispose(
                                                        &mut *root,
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
                                                    let failure =
                                                        crate::poll::mismatched(key, cause);
                                                    match crate::poll::dispose(
                                                        &mut *root,
                                                        key,
                                                        Completion::Sync { result },
                                                        Err(failure),
                                                    ) {
                                                        Ok(()) => continue 'drain,
                                                        Err(error) => break 'resolve Err(error),
                                                    }
                                                }
                                            };
                                        break 'resolve Ok(output
                                            .insert(outputs::synced(bound.complete(), result)));
                                    }
                                }
                            };
                            let event = match resolved {
                                Ok(event) => event,
                                Err(Stopped { state, cause }) => {
                                    if let Some(buffer) = state {
                                        buffer.release(&mut root.local);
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

    pub(crate) fn park(
        &mut self,
        events: ControlFlow<M::Held, poll::Drain>,
        status: ControlFlow<()>,
    ) -> Result<ControlFlow<(), bool>, poll::Error>
    where
        M: modes::Mode<'d>,
    {
        M::park(self);
        self.parked(events, status)
    }

    fn parked<H>(
        &mut self,
        events: ControlFlow<H, poll::Drain>,
        status: ControlFlow<()>,
    ) -> Result<ControlFlow<(), bool>, poll::Error> {
        if status.is_break() {
            return Ok(ControlFlow::Break(()));
        }
        Ok(ControlFlow::Continue(self.quiesce(events)?))
    }

    pub(crate) fn quiesce<H>(
        &mut self,
        events: ControlFlow<H, poll::Drain>,
    ) -> Result<bool, poll::Error> {
        match events {
            ControlFlow::Break(_) => Ok(false),
            ControlFlow::Continue(poll::Drain::Pending) => {
                let _commit = self.sync()?;
                Ok(false)
            }
            ControlFlow::Continue(poll::Drain::Drained) => Ok(true),
        }
    }

    pub(crate) fn sync(&mut self) -> Result<poll::Commit, poll::Error> {
        life::Lifecycle::commit(self.driver, self.turn.reactor())
    }

    pub(crate) fn wait_for(
        &mut self,
        span: Option<time::Duration>,
        source: impl Time,
    ) -> Result<(), poll::Error> {
        life::Lifecycle::wait(self.driver, self.turn.reactor(), source.limit(span))
    }

    pub(crate) fn quiet(&self) -> bool {
        !self.turn.is_exhausted() && !self.driver.driver_ref().ready().has_ready()
    }
}

impl<'scope, 'turn, 'app, 'd: 'app, D, S, Report: crate::io::Report>
    Core<'scope, 'd, modes::App<'turn, 'app, 'd, D, S>, Report>
where
    D: executor::raw::App<'d>,
{
    pub(crate) fn park_native(&mut self) {
        if D::PARK {
            let stored = self.mode.token.pin_mut(self.mode.stored).project();
            // SAFETY: this exact installed root retains its admitted plan.
            unsafe {
                stored
                    .park
                    .run::<D>(stored.app, self.turn.turn(), &mut *self.driver)
            };
        }
    }

    pub(crate) fn progress<const STOP: bool>(
        &self,
        mut waits: Option<&mut schedule::Waits<'d>>,
    ) -> ControlFlow<()> {
        let driver = self.driver.driver_ref();
        let view = executor::raw::Progress::new(&self.driver.local.region, driver.clock());
        let app = self
            .mode
            .token
            .borrow_pin(self.mode.stored)
            .project_ref()
            .app;
        D::progress::<STOP>(app, view, waits.as_deref_mut())?;
        if STOP && driver.has_deferred() {
            return ControlFlow::Break(());
        }
        if let Some(waits) = waits
            && (!STOP || waits.as_ref().is_some())
            && let Some(due) = driver.timer().earliest()
        {
            waits.until(due);
        }
        ControlFlow::Continue(())
    }

    fn wait_span(&self, source: impl Time) -> Option<time::Duration> {
        if self.quiet() {
            let mut waits = schedule::Waits::new();
            if self.progress::<false>(Some(&mut waits)).is_break() {
                Some(time::Duration::ZERO)
            } else {
                match waits.as_ref() {
                    Some(schedule::Wait::Until(due)) => Some(source.timeout(*due)),
                    _ => None,
                }
            }
        } else {
            Some(time::Duration::ZERO)
        }
    }

    pub(crate) fn wait_native(&mut self, source: impl Time) -> Result<(), poll::Error> {
        let span = self.wait_span(source);
        self.wait_for(span, source)
    }

    pub(crate) fn complete<C: Time>(
        &mut self,
        events: ControlFlow<(), poll::Drain>,
        status: ControlFlow<()>,
    ) -> Result<ControlFlow<(), bool>, drive::Error>
    where
        modes::App<'turn, 'app, 'd, D, S>: modes::Mode<'d, Held = ()>,
    {
        modes::Mode::park(self);
        self.completed::<C>(events, status)
    }

    fn completed<C: Time>(
        &mut self,
        events: ControlFlow<(), poll::Drain>,
        status: ControlFlow<()>,
    ) -> Result<ControlFlow<(), bool>, drive::Error> {
        match self.parked(events, status)? {
            ControlFlow::Break(()) => return Ok(ControlFlow::Break(())),
            ControlFlow::Continue(false) => return Ok(ControlFlow::Continue(false)),
            ControlFlow::Continue(true) => {}
        }
        let fixed = !C::FIXED || {
            if !self.quiet() {
                false
            } else {
                let mut waits = schedule::Waits::new();
                self.progress::<false>(Some(&mut waits)).is_continue()
                    && match waits.as_ref() {
                        Some(schedule::Wait::Until(due)) => {
                            *due > self.driver.driver_ref().clock().now()
                        }
                        _ => true,
                    }
                    && !self.driver.driver_ref().has_deferred()
            }
        };
        let commit = self.sync()?;
        Ok(ControlFlow::Continue(
            fixed && matches!(commit, poll::Commit::Drained),
        ))
    }
}

impl<'turn, 'app, 'd: 'app, D, Report: crate::io::Report>
    Core<
        'turn,
        'd,
        modes::App<'turn, 'app, 'd, D, (ControlFlow<(), poll::Drain>, ControlFlow<()>)>,
        Report,
    >
where
    D: executor::raw::App<'d>,
{
    pub fn step(&mut self) -> Option<(D::View<'_>, crate::control::Step<'_, 'd>)>
    where
        D: crate::control::Control<'d>,
    {
        let step = self.turn.turn().next_step(self.driver.context())?;
        let owner = self.mode.token.pin_mut(self.mode.stored).project().app;
        // SAFETY: this is the exact installed pinned owner, borrowed only for this step.
        Some((unsafe { D::root(owner) }, step))
    }

    pub fn wait<C: Input<'d>>(
        mut self,
        source: C,
        timeout: time::Duration,
    ) -> Result<(), drive::Error> {
        let source = source
            .admit(self.driver.driver_ref().clock())
            .map_err(Into::into)?;
        let (events, status) = self.mode.state;
        self.park_native();
        match self.parked(events, status)? {
            ControlFlow::Break(()) => Err(drive::Error::Shutdown),
            ControlFlow::Continue(idle) => {
                if idle {
                    let span = self.wait_span(source);
                    self.wait_for(Some(span.map_or(timeout, |span| span.min(timeout))), source)?;
                }
                Ok(())
            }
        }
    }

    pub fn finish(mut self) -> Result<bool, drive::Error> {
        let (events, status) = self.mode.state;
        self.park_native();
        match self.completed::<Wall>(events, status)? {
            ControlFlow::Break(()) => Err(drive::Error::Shutdown),
            ControlFlow::Continue(done) => Ok(done),
        }
    }
}

const _: () = {
    assert!(mem::size_of::<Boot<'_, '_, ()>>() == 2 * mem::size_of::<usize>());
    assert!(mem::align_of::<Boot<'_, '_, ()>>() == mem::align_of::<usize>());
};
