use std::pin;
use attempt::Report as _;
use dope_core::{
    driver::{self, route::Identity, schedule},
    io::{event::net::{connect, socket}, socket::pending as socket_pending},
};
use o3::depot::raw::Proof;
use crate::{
    app::env,
    client::{
        app, attempt,
        close::{Capacity, Directive, Reason},
        conn::{State, flow, engine::{
            self, liveness::{self, refresh},
            ops::{close, fail, opens, phase, retire}, transfer::send,
        }},
        deadline, side::mode::Mode,
    },
    network::connection::{event, pool::{self, recv::storage::tail}, setup},
};

/// Executes socket-open and connection-completion transitions for one engine shape.
pub(in crate::client) trait Connect<'d, ID: Identity, A, S, E>:
    opens::Phase<'d, ID, A, S, E>
where
    A: app::Receive<'d, ID> + app::Application<'d, ID>,
    S: attempt::Control<'d, E::Transport, ID>,
    E: env::Spec<Wire = A::Wire>,
    E::Transport: dope_net::Transport,
{
    fn socket(
        self: pin::Pin<&mut Self>,
        done: socket::Completion<'d>,
        turn: schedule::Turn<'_, 'd>,
        driver: &mut driver::Context<'_, 'd>,
    );

    fn try_connect(
        self: pin::Pin<&mut Self>,
        done: connect::Completion<'d>,
        turn: schedule::Turn<'_, 'd>,
        driver: &mut driver::Context<'_, 'd>,
    ) -> Result<(), connect::Completion<'d>>;
}

impl<'w, 'd: 'w, ID: Identity + 'd, A, S, E, X> Connect<'d, ID, A, S, E>
    for engine::Machine<'w, 'd, ID, A, S, E, X>
where
    A: app::Receive<'d, ID> + app::Lifecycle<'w, 'd, ID>,
    S: attempt::Control<'d, E::Transport, ID>,
    S::Error: attempt::Report<'d, ID, A>,
    S::Mode: close::Finalize<'d, ID, A, S, E::Transport>,
    E: env::Spec<Wire = A::Wire>,
    E::Transport: dope_net::Transport,
    X: Mode<'d, ID> + liveness::Schedule<'d, ID, <E::Transport as dope_net::Transport>::Prepared>,
    A::Requests: send::Policy<'w, 'd, ID, A>,
    A::Failure: fail::Fail<'d, ID, A, S, E::Transport>,
    A::Continuation: liveness::Inspection<'d, ID, A>,
    A::Connect: phase::Phase<'w, 'd, ID, A, S, E, X>,
    Self: opens::Phase<'d, ID, A, S, E>,
{
    fn socket(
        self: pin::Pin<&mut Self>,
        done: socket::Completion<'d>,
        turn: schedule::Turn<'_, 'd>,
        driver: &mut driver::Context<'_, 'd>,
    ) {
        use dope_core::io::event::net::socket::{Failure, Outcome};
        let this = self.project();
        let liveness::Links { pool, addresses, liveness, .. } = this.links;
        let pool::Connections { keys, flights, slab, egress, runtime, pending } = &mut **pool;
        let mut context: engine::Context<'_, 'd, ID, A, S, E, X> = engine::Context {
            app: this.app, controller: this.controller, liveness,
            shutdown: this.shutdown, target: this.drive.target(),
        };
        let (target, done) = done.into_parts();
        let key = match keys.parse(target) {
            Ok(parsed) => parsed.connection(),
            Err(_) => return,
        };
        let tail::Table { slab: nodes, tail, storage } = slab;
        let Ok(mut entry) = nodes.access().try_occupied(key.parts()) else { return; };
        let done = match done {
            Outcome::Created(made) => Ok(made),
            Outcome::Failed(Failure::Create(error)) => Err(error),
            Outcome::Failed(Failure::Retired) => return,
        };
        let slot = &mut **entry.get_mut();
        let owner = slot.state.owner.attempt();
        let opts = slot.state.options();
        let cause = match done {
            Err(error) => event::ConnectError::Create(error),
            Ok(made) => {
                let addr = addresses.prepared(slot);
                match slot.control.engine.created(
                    made, opts, addr, key.target(), flights, driver,
                ) {
                    setup::Submission::Pending => return,
                    setup::Submission::Failed(cause) => match cause {
                        socket_pending::Cause::Submit(error) => event::ConnectError::Admission(error),
                        socket_pending::Cause::Option(error) => event::ConnectError::Option(error),
                    },
                }
            }
        };
        let resident = tail::Slot { entry, tail };
        let recv = unsafe { Proof::new((storage, key)) }.into();
        retire::fail(
            &mut context, resident, recv, owner, cause,
            flights, egress, runtime, pending, turn, driver,
        );
    }

    fn try_connect(
        self: pin::Pin<&mut Self>,
        done: connect::Completion<'d>,
        turn: schedule::Turn<'_, 'd>,
        driver: &mut driver::Context<'_, 'd>,
    ) -> Result<(), connect::Completion<'d>> {
        let now = driver.driver_ref().clock().now();
        let this = self.project();
        let liveness::Links { pool, addresses, liveness, .. } = this.links;
        let pool::Connections { keys, flights, slab, egress, runtime, pending } = &mut **pool;
        let mut context = engine::Context {
            app: this.app, controller: this.controller, liveness,
            shutdown: this.shutdown, target: this.drive.target(),
        };
        let key = match keys.parse(done.token()) {
            Ok(parsed) => parsed.connection(),
            Err(_) => return Err(done),
        };
        let (mut resident, mut recv) = match slab.try_entry(key) {
            Ok(pair) => pair,
            Err(_) => return Err(done),
        };
        let slot = &mut **resident.get_mut();
        let closing = slot.control.engine.operations.lifecycle.is_closing();
        match slot.control.engine.complete(done) {
            setup::Completion::Stale(done) => return Err(done),
            setup::Completion::Failed(error) => {
                context.liveness.cancel(&slot.control, context.target, deadline::Kind::Connect);
                let owner = slot.state.owner.attempt();
                let cause = match error {
                    connect::Error::Option(error) => event::ConnectError::Option(error),
                    connect::Error::Connect(error) => event::ConnectError::Connect(error),
                };
                retire::fail(
                    &mut context, resident, recv, owner, cause,
                    flights, egress, runtime, pending, turn, driver,
                );
                return Ok(());
            }
            setup::Completion::Cancelled => {
                drop(close::close_entry(
                    &mut context, resident, recv, Reason::Transport,
                    flights, egress, runtime, pending, turn, driver,
                ));
                return Ok(());
            }
            setup::Completion::Ready if closing => {
                drop(close::close_entry(
                    &mut context, resident, recv, Reason::Transport,
                    flights, egress, runtime, pending, turn, driver,
                ));
                return Ok(());
            }
            setup::Completion::Ready => {}
        }
        let slot = &mut **resident.get_mut();
        context.liveness.cancel(&slot.control, context.target, deadline::Kind::Connect);
        let owner = slot.state.owner.attempt();
        if let Err(failure) = recv.rearm.submit(slot, flights, driver) {
            retire::fail(
                &mut context, resident, recv, owner,
                event::ConnectError::Admission(failure),
                flights, egress, runtime, pending, turn, driver,
            );
            return Ok(());
        }
        let peer = <A::Connect as phase::Phase<'w, 'd, ID, A, S, E, X>>::peer(addresses, slot);
        let disposition = {
            let (_, queue) = egress.lanes.bind_mut(key);
            <A::Connect as phase::Phase<'w, 'd, ID, A, S, E, X>>::connected(
                &mut context, slot, queue, pending.bound(key), this.drive.as_ref().get_ref(),
                *this.connection_lifetime, owner, peer, now, turn.reborrow(), driver,
            )
        };
        match disposition {
            phase::Disposition::Active => {
                let Some((current, input)) =
                    <A::Requests as send::Policy<'w, 'd, ID, A>>::submit_entry::<false, true, S, E, X>(
                        &mut context, resident, recv, flights, egress, runtime, pending,
                        turn.reborrow(), driver,
                    )
                else { return Ok(()); };
                resident = current;
                recv = input;
                refresh::inspect::<ID, A, E, X>(
                    context.app, &**resident.get(), context.liveness, context.target, now, driver,
                );
            }
            phase::Disposition::Closing => {
                drop(<A::Requests as send::Policy<'w, 'd, ID, A>>::submit_entry::<false, false, S, E, X>(
                    &mut context, resident, recv, flights, egress, runtime, pending, turn, driver,
                ));
                return Ok(());
            }
            phase::Disposition::Discarded => {}
            phase::Disposition::Retire(reason) => {
                drop(close::close_entry(
                    &mut context, resident, recv, reason,
                    flights, egress, runtime, pending, turn, driver,
                ));
                return Ok(());
            }
            phase::Disposition::Exhausted => {
                let rule = Directive::cut_final(Reason::Capacity(Capacity::IdentityExhausted));
                match State::apply(&mut **resident.get_mut(), rule) {
                    flow::Apply::Applied(_) => {}
                    flow::Apply::Sealed => return Ok(()),
                }
                drop(close::close_entry(
                    &mut context, resident, recv, rule.reason(),
                    flights, egress, runtime, pending, turn, driver,
                ));
                return Ok(());
            }
            phase::Disposition::Rejected(cause) => {
                cause.report(
                    attempt::Completion::reported(owner, context.controller), context.app, driver,
                );
                drop(close::close_entry(
                    &mut context, resident, recv, Reason::Transport,
                    flights, egress, runtime, pending, turn, driver,
                ));
                return Ok(());
            }
            phase::Disposition::Failed(error) => {
                retire::fail(
                    &mut context, resident, recv, owner, event::ConnectError::State(error),
                    flights, egress, runtime, pending, turn, driver,
                );
                return Ok(());
            }
        }
        drop(close::maybe_entry(
            &mut context, resident, recv, flights, egress, runtime, pending, turn, driver,
        ));
        Ok(())
    }
}
