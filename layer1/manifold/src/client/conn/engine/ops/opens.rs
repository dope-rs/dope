use crate::client::attempt::Issue as _;
use crate::client::conn::open;
use std::convert::Infallible;

use crate::{
    app::env,
    client::{
        app,
        attempt::{self, queue::mailbox},
        close::{self, Directive},
        conn::{
            Closing,
            engine::{self, liveness, ops::close::Finalize},
        },
        deadline,
    },
    network::{
        conn::slot::types::Access as _,
        wire::{self, open::Error},
    },
    service::{
        self,
        bindings::failures::{self, start, start::Sink as _},
        discover, sync,
    },
    timing,
};
use dope_core::driver::{
    self,
    route::Identity,
    schedule::{self, clock},
};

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

pub(in crate::client::conn::engine) trait Phase<'d, ID: Identity> {
    type Cancel: Copy;
    const CANCEL: Option<Self::Cancel>;

    fn cancel(&mut self, cancel: Self::Cancel, turn: schedule::Turn<'_, 'd>);

    fn poll(
        &mut self,
        drive: &mut engine::Drive<'d, ID>,
        now: clock::Moment<'d>,
        driver: &mut driver::Local<'d>,
    ) -> Step<'d>;
}

type Local<'source, 'd, ID, N, E, X, F, C, O> = engine::Bundle<
    ID,
    N,
    &'source mailbox::Domain<'d, <E as env::Spec>::Transport, C, O, ID>,
    E,
    X,
    F,
>;

impl<'source, 'w, 'd, ID, N, E, X, F, C, O> Phase<'d, ID>
    for engine::Peers<'w, 'd, Local<'source, 'd, ID, N, E, X, F, C, O>>
where
    ID: Identity + 'd,
    E: env::Spec,
    E::Wire: wire::Spec + 'd,
    N: app::Failed<'w, 'd, E::Wire, ID, &'source mailbox::Domain<'d, E::Transport, C, O, ID>>
        + app::Exhausted<'w, 'd, E::Wire, ID, &'source mailbox::Domain<'d, E::Transport, C, O, ID>>,
    X: liveness::Schedule<'d, ID, <E::Transport as dope_net::Transport>::Prepared>,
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

    fn cancel(&mut self, _: (), turn: schedule::Turn<'_, 'd>) {
        loop {
            let Some(permit) = turn.reborrow().maint().lease() else {
                return;
            };
            let Some((attempt, key)) = self.state.controller.take() else {
                drop(permit);
                return;
            };
            let _ = permit.into_parts();
            let pool = &mut self.links.pool;
            let Ok(mut resident) = pool.slab.access().try_occupied(key.parts()) else {
                continue;
            };
            let (_, (local, _)) = resident.get_mut();
            if local.owner.attempt() == attempt {
                Closing::apply(
                    local.closing.state.get_mut(),
                    Directive::reconnect(close::Reason::Local(
                        close::LocalOrigin::OperationCancelled,
                    )),
                );
                pool.pending.bound(key).wake();
            }
        }
    }

    fn poll(
        &mut self,
        drive: &mut engine::Drive<'d, ID>,
        now: clock::Moment<'d>,
        driver: &mut driver::Local<'d>,
    ) -> Step<'d> {
        let Some((key, plan)) = self.state.controller.poll() else {
            return Step::Idle;
        };
        let target = drive.target();
        let state = &mut self.state;
        let (conn, cause) = match self.links.open(key, &plan, driver) {
            open::Attempt::Submitted((control, (local, _))) => {
                let conn = control.fields().key;
                match state.controller.bind(key, conn) {
                    Ok(()) => {
                        state.liveness.arm_after(
                            control,
                            target,
                            deadline::Fixed::Connect,
                            now,
                            <E::Timing as timing::Policy>::CONNECT_DEADLINE,
                        );
                        drive.reset_retry();
                        return Step::Continue;
                    }
                    Err(cause) => {
                        Closing::apply(
                            local.closing.state.get_mut(),
                            Directive::reconnect(close::Reason::Transport),
                        );
                        (conn, cause)
                    }
                }
            }
            open::Attempt::Deferred(cause) => {
                if let Err(error) = state.controller.defer(key, plan) {
                    <_ as Finalize<'w, 'd, Local<'source, 'd, ID, N, E, X, F, C, O>>>::report::<
                        false,
                    >(&state.controller, error, &mut state.app, driver);
                }
                return cause.into();
            }
            open::Attempt::Failed(error) => {
                if let Err(cause) = state.controller.reject(key) {
                    <_ as Finalize<'w, 'd, Local<'source, 'd, ID, N, E, X, F, C, O>>>::report::<
                        false,
                    >(&state.controller, cause, &mut state.app, driver);
                }
                return report::<ID, E::Wire, N, F, _>(
                    &mut state.app,
                    &state.failure,
                    state.controller.reported(key),
                    error,
                    driver,
                );
            }
        };
        self.links.pool.pending.bound(conn).wake();
        <_ as Finalize<'w, 'd, Local<'source, 'd, ID, N, E, X, F, C, O>>>::report::<false>(
            &state.controller,
            cause,
            &mut state.app,
            driver,
        );
        Step::Continue
    }
}

impl<'w, 'd, ID, A, E, X, R, I, const N: usize, D, F> Phase<'d, ID>
    for engine::Peers<
        'w,
        'd,
        engine::Bundle<ID, A, service::Pool<'d, ID, E::Transport, R, I, N, D>, E, X, F>,
    >
where
    ID: Identity + 'd,
    E: env::Spec,
    E::Wire: wire::Spec + 'd,
    A: app::Exhausted<'w, 'd, E::Wire, ID>,
    X: liveness::Schedule<'d, ID, <E::Transport as dope_net::Transport>::Prepared>,
    R: sync::Policy,
    I: Eq,
    D: discover::Driver<'d>,
    D::Feedback: discover::Eligibility<'d, I>,
    F: failures::Source<A>,
    F::Sink: start::Sink<'w, 'd, E::Wire, ID>,
{
    type Cancel = Infallible;
    const CANCEL: Option<Self::Cancel> = None;

    fn cancel(&mut self, cancel: Infallible, _: schedule::Turn<'_, 'd>) {
        match cancel {}
    }

    fn poll(
        &mut self,
        drive: &mut engine::Drive<'d, ID>,
        now: clock::Moment<'d>,
        driver: &mut driver::Local<'d>,
    ) -> Step<'d> {
        let target = drive.target();
        let outcome = {
            self.state.controller.poll::<A, E, X>(
                &mut self.links,
                &mut self.state.liveness,
                now,
                target,
                driver,
            )
        };
        match outcome {
            service::Opening::Submitted => {
                drive.reset_retry();
                Step::Continue
            }
            service::Opening::Deferred(cause) => cause.into(),
            service::Opening::Failed { attempt, error } => {
                let state = &mut self.state;
                report::<ID, E::Wire, A, F, _>(
                    &mut state.app,
                    &state.failure,
                    state.controller.reported(attempt),
                    error,
                    driver,
                )
            }
            service::Opening::Backoff(at) => Step::Backoff(at),
            service::Opening::Idle => Step::Idle,
        }
    }
}
