use std::{
    mem::{ManuallyDrop, MaybeUninit},
    pin,
};

use crate::client::open as opening;
use crate::network::{
    connection::{
        pool::{self, pending},
        setup,
        slot::types,
    },
    wire::{
        self,
        open::{self, Runtime as _},
    },
};
use attempt::Report as _;
use dope_core::driver::{
    self,
    route::Identity,
    schedule::{self, clock},
};
use dope_core::{
    driver::{result, retained::flight, route::table},
    io::{fd::handles::Creation, fd::outbound, socket::Prepared as _},
};
use o3::depot::{arena::slab, index::Initialized, raw::Proof};

use crate::{
    app::env,
    client::{
        app::{self, defer},
        attempt::{self, queue},
        close::{self, Directive},
        conn::{
            self,
            engine::{self, liveness},
        },
        deadline,
        side::{self, mode::Mode},
    },
    service::{self, discover, sync},
    timing,
};

pub(crate) enum Step<'d> {
    Continue,
    Stop,
    Retry,
    Backoff(clock::Deadline<'d>),
    Idle,
}

impl From<opening::Deferred> for Step<'_> {
    fn from(cause: opening::Deferred) -> Self {
        match cause {
            opening::Deferred::Capacity => Self::Stop,
            opening::Deferred::WireBackpressure | opening::Deferred::Submission(_) => Self::Retry,
        }
    }
}

fn report<'w, 'd: 'w, ID: Identity, A>(
    app: &mut A,
    key: attempt::Completion<'_, 'd, ID>,
    cause: opening::Failure<open::Error<'w, A::Wire>>,
    driver: &mut driver::Local<'d>,
) -> Step<'d>
where
    A: app::Lifecycle<'w, 'd, ID> + app::Opened<'w, 'd, ID> + app::Exhausted<'d, ID>,
{
    match cause.into_wire() {
        Ok(cause) => app.open(key, cause, driver),
        Err(cause) => app.exhaust(key, cause, driver),
    }
    Step::Continue
}

trait Deferred<'d, ID: Identity, A: app::Application<'d, ID>> {
    fn report(
        app: &mut A,
        key: attempt::Id<'d, ID>,
        cause: opening::Deferred,
        driver: &mut driver::Local<'d>,
    ) -> Step<'d>;
}

impl<'d, ID: Identity, A: app::Application<'d, ID, Deferred = Self>> Deferred<'d, ID, A>
    for defer::Controlled
{
    fn report(
        _: &mut A,
        _: attempt::Id<'d, ID>,
        cause: opening::Deferred,
        _: &mut driver::Local<'d>,
    ) -> Step<'d> {
        cause.into()
    }
}

impl<'d, ID: Identity, A> Deferred<'d, ID, A> for defer::Observed
where
    A: app::Application<'d, ID, Deferred = Self> + app::Deferred<'d, ID>,
{
    fn report(
        app: &mut A,
        key: attempt::Id<'d, ID>,
        cause: opening::Deferred,
        driver: &mut driver::Local<'d>,
    ) -> Step<'d> {
        app.deferred(key, cause, driver);
        cause.into()
    }
}

pub(crate) trait Phase<'d, ID: Identity, A, S, E>
where
    A: app::Application<'d, ID>,
    S: attempt::Control<'d, E::Transport, ID>,
    E: env::Spec<Wire = A::Wire>,
    E::Transport: dope_net::Transport,
{
    fn cancel_attempts(self: pin::Pin<&mut Self>, _: schedule::Turn<'_, 'd>) {}

    fn poll(
        self: pin::Pin<&mut Self>,
        now: clock::Moment<'d>,
        driver: &mut driver::Local<'d>,
    ) -> Step<'d>;
}

impl<'source, 'w, 'd: 'w, ID: Identity + 'd, A, E, X>
    Phase<'d, ID, A, queue::Control<'source, 'd, E::Transport, ID>, E>
    for engine::Machine<'w, 'd, ID, A, queue::Control<'source, 'd, E::Transport, ID>, E, X>
where
    A: app::Lifecycle<'w, 'd, ID> + app::Opened<'w, 'd, ID> + app::Failed<'d, ID>,
    E: env::Spec<Wire = A::Wire>,
    E::Transport: dope_net::Transport,
    X: Mode<'d, ID> + liveness::Schedule<'d, ID, <E::Transport as dope_net::Transport>::Prepared>,
    A::Deferred: Deferred<'d, ID, A>,
{
    fn cancel_attempts(mut self: pin::Pin<&mut Self>, turn: schedule::Turn<'_, 'd>) {
        loop {
            let Some(permit) = turn.reborrow().maint().lease() else {
                return;
            };
            let Some((attempt, key)) = self.as_mut().project().controller.take() else {
                drop(permit);
                return;
            };
            let _ = permit.into_parts();
            let this = self.as_mut().project();
            let pool = &mut *this.links.pool;
            let Ok(mut resident) = pool.slab.access().try_occupied(key.parts()) else {
                continue;
            };
            let slot = &mut **resident.get_mut();
            if slot.state.owner.attempt() == attempt {
                crate::client::conn::closing::Closing::apply(
                    &mut slot.state.closing.state,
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
        let Some((key, plan)) = self.as_mut().project().controller.poll() else {
            return Step::Idle;
        };
        let target = self.as_ref().backoff();
        let mut fields = self.as_mut().project();
        let liveness::Links {
            pool,
            outbound,
            addresses,
            liveness,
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
        match stage::<ID, A, E::Transport>(
            &mut slab.slab,
            **keys,
            flights,
            runtime,
            pending,
            outbound,
            addresses,
            *primary,
            key,
            &plan,
            driver,
        ) {
            opening::Attempt::Submitted(mut staged) => {
                let slot = &mut **staged.get_mut();
                let conn = slot.key();
                match fields.controller.bind(key, conn) {
                    Ok(()) => {
                        liveness.arm_after(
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
                        crate::client::conn::closing::Closing::apply(
                            &mut resident.get_mut().state.closing.state,
                            Directive::reconnect(close::Reason::Transport),
                        );
                        pending.bound(conn).wake();
                        drop(resident);
                        cause.report(
                            attempt::Completion::reported(key, fields.controller),
                            fields.app,
                            driver,
                        );
                    }
                }
                Step::Continue
            }
            opening::Attempt::Deferred(cause) => {
                if let Err(error) = fields.controller.defer(key, plan) {
                    error.report(
                        attempt::Completion::reported(key, fields.controller),
                        fields.app,
                        driver,
                    );
                }
                A::Deferred::report(fields.app, key, cause, driver)
            }
            opening::Attempt::Failed(error) => {
                if let Err(cause) = fields.controller.reject(key) {
                    cause.report(
                        attempt::Completion::reported(key, fields.controller),
                        fields.app,
                        driver,
                    );
                }
                report(
                    fields.app,
                    attempt::Completion::reported(key, fields.controller),
                    error,
                    driver,
                )
            }
        }
    }
}

impl<'w, 'd: 'w, ID: Identity + 'd, A, E, X, R, I, const N: usize, F>
    Phase<'d, ID, A, service::Pool<'d, ID, E::Transport, R, I, N, F>, E>
    for engine::Machine<'w, 'd, ID, A, service::Pool<'d, ID, E::Transport, R, I, N, F>, E, X>
where
    A: app::Lifecycle<'w, 'd, ID> + app::Opened<'w, 'd, ID> + app::Exhausted<'d, ID>,
    E: env::Spec<Wire = A::Wire>,
    E::Transport: dope_net::Transport,
    X: Mode<'d, ID> + liveness::Schedule<'d, ID, <E::Transport as dope_net::Transport>::Prepared>,
    R: sync::Policy,
    I: Eq,
    F: discover::Eligibility<'d, I>,
    A::Deferred: Deferred<'d, ID, A>,
{
    fn poll(
        mut self: pin::Pin<&mut Self>,
        now: clock::Moment<'d>,
        driver: &mut driver::Local<'d>,
    ) -> Step<'d> {
        let target = self.as_ref().backoff();
        let outcome = {
            let fields = self.as_mut().project();
            fields
                .controller
                .poll::<A, E, X>(fields.links, now, target, driver)
        };
        match outcome {
            service::Opening::Submitted => {
                self.as_mut().project().drive.as_mut().reset_retry();
                Step::Continue
            }
            service::Opening::Deferred { attempt, cause } => {
                A::Deferred::report(self.as_mut().project().app, attempt, cause, driver)
            }
            service::Opening::Failed { attempt, error } => {
                let fields = self.as_mut().project();
                report(
                    fields.app,
                    attempt::Completion::reported(attempt, fields.controller),
                    error,
                    driver,
                )
            }
            service::Opening::Backoff(at) => Step::Backoff(at),
            service::Opening::Idle => Step::Idle,
        }
    }
}

pub(crate) fn stage<'slot, 'w, 'd: 'w, ID, A, T>(
    nodes: &'slot mut table::Slab<ManuallyDrop<engine::Slot<'w, 'd, ID, A>>, ID>,
    keys: pool::Keyspace<'d, ID>,
    flights: &flight::Slots<'d, ID>,
    runtime: &mut <A::Wire as wire::Spec>::Runtime<'w, 'd, ID>,
    pending: &pending::Queue<'d, ID>,
    outbound: &outbound::Reserved<'d, ID>,
    addresses: &mut pool::outbound::AddressTable<'d, ID, T::Prepared>,
    capacity: table::conn::Capacity,
    attempt: attempt::Id<'d, ID>,
    plan: &attempt::StreamTarget<T>,
    driver: &mut driver::Local<'d>,
) -> opening::Attempt<
    table::entries::vacant::Staged<'slot, ManuallyDrop<engine::Slot<'w, 'd, ID, A>>, ID>,
    open::Error<'w, A::Wire>,
>
where
    ID: Identity + 'd,
    A: app::Application<'d, ID>,
    T: dope_net::Transport,
{
    use opening::Attempt::{Deferred, Failed, Submitted};
    let lease = match pending.reserve(nodes, capacity) {
        Ok(lease) => lease,
        Err(slab::Vacancy::Full) => return Deferred(opening::Deferred::Capacity),
        Err(slab::Vacancy::IdentityExhausted) => {
            return Failed(opening::Failure::IdentityExhausted);
        }
    };
    let key = keys.bind_table(lease.key());
    let fd = match outbound.bind(key.target()) {
        Ok(fd) => fd,
        Err(slab::Vacancy::Full) => return Deferred(opening::Deferred::Capacity),
        Err(slab::Vacancy::IdentityExhausted) => {
            return Failed(opening::Failure::IdentityExhausted);
        }
    };
    // The caller splits one Links value; its immutable admitted extents pair this vacancy.
    let address: &mut MaybeUninit<T::Prepared> =
        unsafe { Proof::<_, Initialized<()>>::new((&mut *addresses, key.index().into_usize())) }
            .into();
    let (wire, send) = match runtime.try_open() {
        Ok(Some(opened)) => opened,
        Ok(None) => return Deferred(opening::Deferred::WireBackpressure),
        Err(error) => return Failed(opening::Failure::Wire(error)),
    };
    let open = match Creation::try_new(driver, flights, fd, plan.peer.stream_spec()) {
        Ok(open) => open,
        Err(error) => {
            let outcome = match error.cause() {
                result::SubmitCause::Full => Deferred(opening::Deferred::Submission(error)),
                result::SubmitCause::IdentityExhausted => {
                    Failed(opening::Failure::Submission(error))
                }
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
    Submitted(lease.stage(ManuallyDrop::new(types::Connection {
        control: types::Control::new(setup, wire, send, key),
        state,
    })))
}
