use crate::{
    app::env,
    client::{
        app, attempt,
        close::{Capacity, Directive, Reason},
        conn::{
            State,
            engine::{
                self,
                liveness::{self, refresh},
                ops::{close, fail, opens, phase, retire},
                transfer::send,
            },
            flow,
        },
        deadline,
        side::mode::Mode,
    },
    network::connection::{
        event,
        pool::{self, change::raw, recv::storage::tail},
        setup,
    },
};
use attempt::Report as _;
use dope_core::{
    driver::{
        life,
        route::{self, Identity},
        schedule,
    },
    io::{
        self,
        event::{
            Member,
            net::{connect, socket},
        },
        socket::pending as socket_pending,
    },
};
use o3::{depot::raw::Proof, mem::slot};
use std::pin;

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
        done: slot::Occupied<'_, socket::Completion<'d>>,
        turn: schedule::Turn<'_, 'd>,
        driver: &mut life::Lifecycle<'d, impl io::Report>,
    );

    fn try_connect<'event, K: route::Selection>(
        self: pin::Pin<&mut Self>,
        done: Member<'event, 'd, connect::Completion<'d>, K>,
        turn: schedule::Turn<'_, 'd>,
        driver: &mut life::Lifecycle<'d, impl io::Report>,
    ) -> Result<(), Member<'event, 'd, connect::Completion<'d>, K>>;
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
        done: slot::Occupied<'_, socket::Completion<'d>>,
        turn: schedule::Turn<'_, 'd>,
        driver: &mut life::Lifecycle<'d, impl io::Report>,
    ) {
        use dope_core::io::event::net::socket::{Failure, Outcome};
        let this = self.project();
        let liveness::Links {
            pool,
            addresses,
            liveness,
            ..
        } = this.links;
        let pool::Connections {
            keys,
            flights,
            slab,
            egress,
            runtime,
            pending,
        } = &mut **pool;
        let mut context: engine::Context<'_, 'd, ID, A, S, E, X> = engine::Context {
            app: this.app,
            controller: this.controller,
            liveness,
            shutdown: this.shutdown,
            target: this.drive.target(),
        };
        let (target, done) = socket::Completion::consume(done);
        let key = match keys.parse(target) {
            Ok(parsed) => parsed.connection(),
            Err(_) => return,
        };
        let tail::Table {
            slab: nodes,
            tail,
            storage,
        } = slab;
        let Ok(mut entry) = nodes.access().try_occupied(key.parts()) else {
            return;
        };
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
                match raw::created(
                    &mut slot.control.engine.establish,
                    made,
                    target,
                    &opts,
                    addr,
                    key.target(),
                    flights,
                    driver.context(),
                ) {
                    setup::Submission::Pending => return,
                    setup::Submission::Failed(cause) => match cause {
                        socket_pending::Cause::Submit(error) => {
                            event::ConnectError::Admission(error)
                        }
                        socket_pending::Cause::Option(error) => event::ConnectError::Option(error),
                    },
                }
            }
        };
        let resident = tail::Slot { entry, tail };
        let recv = unsafe { Proof::new((storage, key)) }.into();
        retire::fail(
            &mut context,
            resident,
            recv,
            owner,
            cause,
            flights,
            egress,
            runtime,
            pending,
            turn,
            driver,
        );
    }

    fn try_connect<'event, K: route::Selection>(
        self: pin::Pin<&mut Self>,
        done: Member<'event, 'd, connect::Completion<'d>, K>,
        turn: schedule::Turn<'_, 'd>,
        driver: &mut life::Lifecycle<'d, impl io::Report>,
    ) -> Result<(), Member<'event, 'd, connect::Completion<'d>, K>> {
        let now = driver.driver_ref().clock().now();
        let this = self.project();
        let liveness::Links {
            pool,
            addresses,
            liveness,
            ..
        } = this.links;
        let pool::Connections {
            keys,
            flights,
            slab,
            egress,
            runtime,
            pending,
        } = &mut **pool;
        let mut context = engine::Context {
            app: this.app,
            controller: this.controller,
            liveness,
            shutdown: this.shutdown,
            target: this.drive.target(),
        };
        let key = match keys.parse(done.get().token()) {
            Ok(parsed) => parsed.connection(),
            Err(_) => return Err(done),
        };
        let (mut resident, mut recv) = match slab.try_entry(key) {
            Ok(pair) => pair,
            Err(_) => return Err(done),
        };
        let slot = &mut **resident.get_mut();
        let closing = slot.control.engine.operations.lifecycle.is_closing();
        match raw::connected(&mut slot.control.engine.establish, done.get()) {
            setup::Completion::Stale => return Err(done),
            setup::Completion::Failed(error) => {
                context
                    .liveness
                    .cancel(&slot.control, context.target, deadline::Kind::Connect);
                let owner = slot.state.owner.attempt();
                let cause = match error {
                    connect::Error::Option(error) => event::ConnectError::Option(error),
                    connect::Error::Connect(error) => event::ConnectError::Connect(error),
                };
                retire::fail(
                    &mut context,
                    resident,
                    recv,
                    owner,
                    cause,
                    flights,
                    egress,
                    runtime,
                    pending,
                    turn,
                    driver,
                );
                return Ok(());
            }
            setup::Completion::Cancelled => {
                drop(close::close_entry(
                    &mut context,
                    resident,
                    recv,
                    Reason::Transport,
                    flights,
                    egress,
                    runtime,
                    pending,
                    turn,
                    driver,
                ));
                return Ok(());
            }
            setup::Completion::Ready if closing => {
                drop(close::close_entry(
                    &mut context,
                    resident,
                    recv,
                    Reason::Transport,
                    flights,
                    egress,
                    runtime,
                    pending,
                    turn,
                    driver,
                ));
                return Ok(());
            }
            setup::Completion::Ready => {}
        }
        let slot = &mut **resident.get_mut();
        context
            .liveness
            .cancel(&slot.control, context.target, deadline::Kind::Connect);
        let owner = slot.state.owner.attempt();
        if let Err(failure) = recv.rearm.submit(slot, flights, driver.context()) {
            retire::fail(
                &mut context,
                resident,
                recv,
                owner,
                event::ConnectError::Admission(failure),
                flights,
                egress,
                runtime,
                pending,
                turn,
                driver,
            );
            return Ok(());
        }
        let peer = <A::Connect as phase::Phase<'w, 'd, ID, A, S, E, X>>::peer(addresses, slot);
        let disposition = {
            let (_, queue) = egress.lanes.bind_mut(key);
            <A::Connect as phase::Phase<'w, 'd, ID, A, S, E, X>>::connected(
                &mut context,
                slot,
                queue,
                pending.bound(key),
                this.drive.as_ref().get_ref(),
                *this.connection_lifetime,
                owner,
                peer,
                now,
                turn.reborrow(),
                driver.context(),
            )
        };
        match disposition {
            phase::Disposition::Active => {
                let Some((current, input)) =
                    <A::Requests as send::Policy<'w, 'd, ID, A>>::submit_entry::<
                        false,
                        true,
                        S,
                        E,
                        X,
                    >(
                        &mut context,
                        resident,
                        recv,
                        flights,
                        egress,
                        runtime,
                        pending,
                        turn.reborrow(),
                        driver,
                    )
                else {
                    return Ok(());
                };
                resident = current;
                recv = input;
                refresh::inspect::<ID, A, E, X>(
                    context.app,
                    &**resident.get(),
                    context.liveness,
                    context.target,
                    now,
                    driver.context(),
                );
            }
            phase::Disposition::Closing => {
                drop(
                    <A::Requests as send::Policy<'w, 'd, ID, A>>::submit_entry::<
                        false,
                        false,
                        S,
                        E,
                        X,
                    >(
                        &mut context,
                        resident,
                        recv,
                        flights,
                        egress,
                        runtime,
                        pending,
                        turn,
                        driver,
                    ),
                );
                return Ok(());
            }
            phase::Disposition::Discarded => {}
            phase::Disposition::Retire(reason) => {
                drop(close::close_entry(
                    &mut context,
                    resident,
                    recv,
                    reason,
                    flights,
                    egress,
                    runtime,
                    pending,
                    turn,
                    driver,
                ));
                return Ok(());
            }
            phase::Disposition::Exhausted => {
                let rule = Directive::cut_final(Reason::Capacity(Capacity::IdentityExhausted));
                match {
                    let connection = &mut **resident.get_mut();
                    State::apply(
                        &mut connection.state,
                        rule,
                        &mut connection.control.engine.operations.lifecycle,
                        &mut connection.control.engine.operations.recv,
                        &mut connection.control.terminal,
                        connection.control.engine.establish.ready_handle(),
                    )
                } {
                    flow::Apply::Applied(_) => {}
                    flow::Apply::Sealed => return Ok(()),
                }
                drop(close::close_entry(
                    &mut context,
                    resident,
                    recv,
                    rule.reason(),
                    flights,
                    egress,
                    runtime,
                    pending,
                    turn,
                    driver,
                ));
                return Ok(());
            }
            phase::Disposition::Rejected(cause) => {
                cause.report(
                    attempt::Completion::reported(owner, context.controller),
                    context.app,
                    driver.context(),
                );
                drop(close::close_entry(
                    &mut context,
                    resident,
                    recv,
                    Reason::Transport,
                    flights,
                    egress,
                    runtime,
                    pending,
                    turn,
                    driver,
                ));
                return Ok(());
            }
            phase::Disposition::Failed(error) => {
                retire::fail(
                    &mut context,
                    resident,
                    recv,
                    owner,
                    event::ConnectError::State(error),
                    flights,
                    egress,
                    runtime,
                    pending,
                    turn,
                    driver,
                );
                return Ok(());
            }
        }
        drop(close::maybe_entry(
            &mut context,
            resident,
            recv,
            flights,
            egress,
            runtime,
            pending,
            turn,
            driver,
        ));
        Ok(())
    }
}
