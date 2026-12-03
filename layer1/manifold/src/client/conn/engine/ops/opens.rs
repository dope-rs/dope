use std::{
    convert::Infallible,
    mem::{ManuallyDrop, MaybeUninit},
    pin,
};

use crate::{
    app::env,
    client::{
        app::{self, resume},
        attempt::{self, queue::mailbox},
        close::{self, Directive},
        conn::{
            self,
            closing::Closing,
            engine::{self, liveness},
        },
        deadline, open,
        side::{self, mode::Mode},
    },
    network::{
        conn::{
            pool::{self, outbound::AddressTable, pending},
            setup,
            slot::types,
        },
        wire::{
            self,
            open::{Error, Runtime as _},
        },
    },
    service::{
        self,
        bindings::failures::{self, start, start::Sink as _},
        discover, sync,
    },
    timing,
};
use dope_core::{
    driver::{
        self, result,
        retained::flight,
        route::{
            Identity,
            table::{self, conn::Capacity, entries::vacant},
        },
        schedule::{self, clock},
    },
    io::{
        fd::{handles, outbound},
        socket::Prepared as _,
    },
};
use o3::depot::{self, arena::slab, index::Initialized};

pub(crate) enum Step<'d> {
    Continue,
    Stop,
    Retry,
    Backoff(clock::Deadline<'d>),
    Idle,
}

impl From<open::Deferred> for Step<'_> {
    fn from(cause: open::Deferred) -> Self {
        match cause {
            open::Deferred::Capacity => Self::Stop,
            open::Deferred::WireBackpressure | open::Deferred::Submission(_) => Self::Retry,
        }
    }
}

fn report<'w, 'd: 'w, ID, W, N, F, R>(
    app: &mut N,
    failure: &F,
    key: attempt::Completion<'_, 'd, ID, R>,
    cause: open::Failure<Error<'w, W>>,
    driver: &mut driver::Local<'d>,
) -> Step<'d>
where
    ID: Identity + 'd,
    W: wire::Spec + 'd,
    N: app::Exhausted<'w, 'd, W, ID, R>,
    F: failures::Source<N>,
    F::Sink: start::Sink<'w, 'd, W, ID, W::OpenFailure, R>,
{
    match cause.into_wire() {
        Ok(cause) => failure.get(app).fail(key, cause, driver),
        Err(cause) => app.exhaust(key, cause, driver),
    }
    Step::Continue
}

pub(crate) trait Phase<'d> {
    type Cancel: Copy;
    const CANCEL: Option<Self::Cancel>;

    fn cancel(machine: pin::Pin<&mut Self>, cancel: Self::Cancel, turn: schedule::Turn<'_, 'd>);

    fn poll(
        self: pin::Pin<&mut Self>,
        now: clock::Moment<'d>,
        driver: &mut driver::Local<'d>,
    ) -> Step<'d>;
}

impl<'source, 'w, 'd: 'w, ID, N, E, X, F, C, O> Phase<'d>
    for engine::Machine<
        'w,
        'd,
        ID,
        N,
        &'source mailbox::Domain<'d, E::Transport, C, O, ID>,
        E,
        X,
        F,
    >
where
    ID: Identity + 'd,
    E: env::Spec,
    E::Wire: wire::Spec + 'd,
    N: app::Failed<'w, 'd, E::Wire, ID, &'source mailbox::Domain<'d, E::Transport, C, O, ID>>
        + app::Exhausted<'w, 'd, E::Wire, ID, &'source mailbox::Domain<'d, E::Transport, C, O, ID>>,
    N::Continuation: resume::Mode<'w, 'd, E::Wire, N, ID>,
    X: Mode<'d, ID> + liveness::Schedule<'d, ID, <E::Transport as dope_net::Transport>::Prepared>,
    F: failures::Source<N>,
    F::Sink: start::Sink<
            'w,
            'd,
            E::Wire,
            ID,
            <E::Wire as wire::Spec>::OpenFailure,
            &'source mailbox::Domain<'d, E::Transport, C, O, ID>,
        >,
{
    type Cancel = ();
    const CANCEL: Option<Self::Cancel> = Some(());

    fn cancel(mut machine: pin::Pin<&mut Self>, _: (), turn: schedule::Turn<'_, 'd>) {
        loop {
            let Some(permit) = turn.reborrow().maint().lease() else {
                return;
            };
            let Some((attempt, key)) = machine.as_mut().project().state.controller.take() else {
                drop(permit);
                return;
            };
            let _ = permit.into_parts();
            let this = machine.as_mut().project();
            let pool = &mut *this.links.pool;
            let Ok(mut resident) = pool.slab.access().try_occupied(key.parts()) else {
                continue;
            };
            let slot = &mut **resident.get_mut();
            if slot.state.owner.attempt() == attempt {
                Closing::apply(
                    slot.state.closing.state.get_mut(),
                    Directive::reconnect(close::Reason::Local(
                        close::LocalOrigin::OperationCancelled,
                    )),
                );
                pool.pending.bound(key).wake();
            }
        }
    }

    fn poll(
        mut self: pin::Pin<&mut Self>,
        now: clock::Moment<'d>,
        driver: &mut driver::Local<'d>,
    ) -> Step<'d> {
        let Some((key, plan)) = self.as_mut().project().state.controller.poll() else {
            return Step::Idle;
        };
        let target = self.as_ref().get_ref().drive.target();
        let mut fields = self.as_mut().project();
        let liveness::Links {
            pool,
            outbound,
            addresses: peers,
            primary,
        } = fields.links;
        let pool::Connections {
            keys,
            flights,
            slab,
            runtime,
            pending,
            ..
        } = &mut **pool;
        let state = fields.state;
        match stage::<ID, N, E::Transport, E::Wire>(
            &mut slab.slab,
            **keys,
            flights,
            runtime,
            pending,
            outbound,
            peers,
            *primary,
            key,
            &plan,
            driver,
        ) {
            open::Attempt::Submitted(mut staged) => {
                let slot = &mut **staged.get_mut();
                let conn = slot.key();
                match state.controller.bind(key, conn) {
                    Ok(()) => {
                        state.liveness.arm_after(
                            &slot.control,
                            target,
                            deadline::Fixed::Connect,
                            now,
                            <E::Timing as timing::Policy>::CONNECT_DEADLINE,
                        );
                        drop(staged.publish());
                        fields.drive.as_mut().reset_retry();
                    }
                    Err(cause) => {
                        let mut resident = staged.publish();
                        Closing::apply(
                            resident.get_mut().state.closing.state.get_mut(),
                            Directive::reconnect(close::Reason::Transport),
                        );
                        pending.bound(conn).wake();
                        drop(resident);
                        <_ as attempt::Report<
                            'w,
                            'd,
                            E::Wire,
                            ID,
                            N,
                            &'source mailbox::Domain<'d, E::Transport, C, O, ID>,
                        >>::report(
                            cause,
                            attempt::Completion::reported(key, &state.controller),
                            &mut state.app,
                            driver,
                        );
                    }
                }
                Step::Continue
            }
            open::Attempt::Deferred(cause) => {
                if let Err(error) = state.controller.defer(key, plan) {
                    <_ as attempt::Report<
                        'w,
                        'd,
                        E::Wire,
                        ID,
                        N,
                        &'source mailbox::Domain<'d, E::Transport, C, O, ID>,
                    >>::report(
                        error,
                        attempt::Completion::reported(key, &state.controller),
                        &mut state.app,
                        driver,
                    );
                }
                cause.into()
            }
            open::Attempt::Failed(error) => {
                if let Err(cause) = state.controller.reject(key) {
                    <_ as attempt::Report<
                        'w,
                        'd,
                        E::Wire,
                        ID,
                        N,
                        &'source mailbox::Domain<'d, E::Transport, C, O, ID>,
                    >>::report(
                        cause,
                        attempt::Completion::reported(key, &state.controller),
                        &mut state.app,
                        driver,
                    );
                }
                report::<ID, E::Wire, N, F, _>(
                    &mut state.app,
                    &state.failure,
                    attempt::Completion::reported(key, &state.controller),
                    error,
                    driver,
                )
            }
        }
    }
}

impl<'w, 'd: 'w, ID, A, E, X, R, I, const N: usize, D, F> Phase<'d>
    for engine::Machine<'w, 'd, ID, A, service::Pool<'d, ID, E::Transport, R, I, N, D>, E, X, F>
where
    ID: Identity + 'd,
    E: env::Spec,
    E::Wire: wire::Spec + 'd,
    A: app::Exhausted<'w, 'd, E::Wire, ID>,
    A::Continuation: resume::Mode<'w, 'd, E::Wire, A, ID>,
    X: Mode<'d, ID> + liveness::Schedule<'d, ID, <E::Transport as dope_net::Transport>::Prepared>,
    R: sync::Policy,
    I: Eq,
    D: discover::Driver<'d>,
    D::Feedback: discover::Eligibility<'d, I>,
    F: failures::Source<A>,
    F::Sink: start::Sink<'w, 'd, E::Wire, ID>,
{
    type Cancel = Infallible;
    const CANCEL: Option<Self::Cancel> = None;

    fn cancel(_: pin::Pin<&mut Self>, cancel: Infallible, _: schedule::Turn<'_, 'd>) {
        match cancel {}
    }

    fn poll(
        mut self: pin::Pin<&mut Self>,
        now: clock::Moment<'d>,
        driver: &mut driver::Local<'d>,
    ) -> Step<'d> {
        let target = self.as_ref().get_ref().drive.target();
        let outcome = {
            let fields = self.as_mut().project();
            fields.state.controller.poll::<A, E, X>(
                fields.links,
                &mut fields.state.liveness,
                now,
                target,
                driver,
            )
        };
        match outcome {
            service::Opening::Submitted => {
                self.as_mut().project().drive.as_mut().reset_retry();
                Step::Continue
            }
            service::Opening::Deferred(cause) => cause.into(),
            service::Opening::Failed { attempt, error } => {
                let fields = self.as_mut().project();
                let state = fields.state;
                report::<ID, E::Wire, A, F, _>(
                    &mut state.app,
                    &state.failure,
                    attempt::Completion::reported(attempt, &state.controller),
                    error,
                    driver,
                )
            }
            service::Opening::Backoff(at) => Step::Backoff(at),
            service::Opening::Idle => Step::Idle,
        }
    }
}

pub(crate) fn stage<'slot, 'w, 'd: 'w, ID, N, T, W>(
    nodes: &'slot mut table::Slab<ManuallyDrop<engine::Slot<'w, 'd, ID, N, W>>, ID>,
    keys: pool::Keyspace<'d, ID>,
    flights: &flight::raw::Slots<'d, ID>,
    runtime: &mut <W as wire::Spec>::Runtime<'w, 'd, ID>,
    pending: &pending::Queue<'d, ID>,
    outbound: &outbound::Reserved<'d, ID>,
    peers: &mut AddressTable<'d, ID, T::Prepared>,
    capacity: Capacity,
    attempt: attempt::Id<'d, ID>,
    plan: &attempt::StreamTarget<T>,
    driver: &mut driver::Local<'d>,
) -> open::Attempt<
    vacant::Staged<'slot, ManuallyDrop<engine::Slot<'w, 'd, ID, N, W>>, ID>,
    Error<'w, W>,
>
where
    ID: Identity + 'd,
    N: app::Application<'w, 'd, W, ID>,
    N::Continuation: resume::Mode<'w, 'd, W, N, ID>,
    W: wire::Spec + 'd,
    T: dope_net::Transport,
{
    use open::Attempt::{Deferred, Failed, Submitted};
    let lease = match pending.reserve(nodes, capacity) {
        Ok(lease) => lease,
        Err(slab::Vacancy::Full) => return Deferred(open::Deferred::Capacity),
        Err(slab::Vacancy::IdentityExhausted) => {
            return Failed(open::Failure::IdentityExhausted);
        }
    };
    let key = keys.bind_table(lease.key());
    let fd = match outbound.bind(key.target()) {
        Ok(fd) => fd,
        Err(slab::Vacancy::Full) => return Deferred(open::Deferred::Capacity),
        Err(slab::Vacancy::IdentityExhausted) => {
            return Failed(open::Failure::IdentityExhausted);
        }
    };
    // SAFETY: the caller splits one Links value; its admitted extents pair this vacancy.
    let address: &mut MaybeUninit<T::Prepared> = unsafe {
        depot::raw::Proof::<_, Initialized<()>>::new((&mut *peers, key.index().into_usize()))
    }
    .into();
    let (wire, send) = match runtime.try_open() {
        Ok(Some(opened)) => opened,
        Ok(None) => return Deferred(open::Deferred::WireBackpressure),
        Err(error) => return Failed(open::Failure::Wire(error)),
    };
    let open = match handles::Creation::try_new(driver, flights, fd, plan.peer.stream_spec()) {
        Ok(open) => open,
        Err(error) => {
            let outcome = match error.cause() {
                result::SubmitCause::Full => Deferred(open::Deferred::Submission(error)),
                result::SubmitCause::IdentityExhausted => Failed(open::Failure::Submission(error)),
            };
            drop(lease);
            runtime.retry(wire, send);
            return outcome;
        }
    };
    let state = conn::State::opening(side::Primary::new(attempt), plan.options);
    address.write(plan.peer);
    let setup = setup::Setup::creating(open);
    setup.ready_handle().set_target(key.target().dispatch());
    Submitted(lease.stage(ManuallyDrop::new(types::Entry::new(
        setup, wire, send, key, state,
    ))))
}
