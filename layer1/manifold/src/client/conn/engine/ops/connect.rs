use crate::{
    app::env,
    client::{
        app, attempt,
        close::Reason,
        conn::engine::{
            self, liveness,
            ops::{close, fail, phase},
            transfer::send,
        },
        deadline,
        side::mode::Mode,
    },
    network::{
        connection::{
            event,
            pool::{self, change::raw, recv::storage::tail},
            setup,
        },
        wire,
    },
};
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

impl<'w, 'd: 'w, ID, N, S, E, X, F> engine::Machine<'w, 'd, ID, N, S, E, X, F>
where
    ID: Identity + 'd,
    E: env::Spec,
    E::Wire: wire::Spec + 'd,
    N: app::Application<'w, 'd, E::Wire, ID>,
    N::Continuation: app::resume::Mode<'w, 'd, E::Wire, N, ID>,
    S: attempt::Control<'d, E::Transport, ID>,
    X: Mode<'d, ID>,
{
    pub(in crate::client) fn socket(
        self: pin::Pin<&mut Self>,
        done: slot::Occupied<'_, socket::Completion<'d>>,
        turn: schedule::Turn<'_, 'd>,
        driver: &mut life::Lifecycle<'d, impl io::Report>,
    ) where
        N::Requests: send::Policy<'w, 'd, E::Wire, ID, N>,
        N::Failure: fail::Fail<'w, 'd, E::Wire, ID, N, S, E::Transport>,
        S::Error: attempt::Report<'w, 'd, E::Wire, ID, N, S::Receipt>,
        S::Mode: close::Finalize<'w, 'd, E::Wire, ID, N, S, E::Transport>,
        X: liveness::Schedule<'d, ID, <E::Transport as dope_net::Transport>::Prepared>,
        N: app::Connected<'w, 'd, E::Wire, ID, S::Receipt, S::Target>,
        S: attempt::Connected<
                'd,
                E::Transport,
                ID,
                <N as app::Application<'w, 'd, E::Wire, ID>>::Connect,
            >,
    {
        use dope_core::io::event::net::socket::{Failure, Outcome};
        let this = self.project();
        let liveness::Links {
            pool, addresses, ..
        } = this.links;
        let pool::Connections {
            keys,
            flights,
            slab,
            egress,
            runtime,
            pending,
        } = &mut **pool;
        let state = this.state;
        let target = this.drive.target();
        let (socket_target, done) = socket::Completion::consume(done);
        let key = match keys.parse(socket_target) {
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
                let addr = addresses.prepared(&slot.control);
                match raw::created(
                    &mut slot.control.engine.establish,
                    made,
                    socket_target,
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
        <N::Failure as fail::Fail<'w, 'd, E::Wire, ID, N, S, E::Transport>>::fail(
            &mut state.controller,
            &mut state.app,
            owner,
            cause,
            driver.context(),
        );
        drop(close::close_entry::<false, _, _, _, _, _, _>(
            state,
            target,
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
    }

    pub(in crate::client) fn try_connect<'event, K: route::Selection>(
        self: pin::Pin<&mut Self>,
        done: Member<'event, 'd, connect::Completion<'d>, K>,
        turn: schedule::Turn<'_, 'd>,
        driver: &mut life::Lifecycle<'d, impl io::Report>,
    ) -> Result<(), Member<'event, 'd, connect::Completion<'d>, K>>
    where
        N::Requests: send::Policy<'w, 'd, E::Wire, ID, N>,
        N::Failure: fail::Fail<'w, 'd, E::Wire, ID, N, S, E::Transport>,
        S::Error: attempt::Report<'w, 'd, E::Wire, ID, N, S::Receipt>,
        S::Mode: close::Finalize<'w, 'd, E::Wire, ID, N, S, E::Transport>,
        X: liveness::Schedule<'d, ID, <E::Transport as dope_net::Transport>::Prepared>,
        N: app::Connected<'w, 'd, E::Wire, ID, S::Receipt, S::Target>,
        S: attempt::Connected<
                'd,
                E::Transport,
                ID,
                <N as app::Application<'w, 'd, E::Wire, ID>>::Connect,
            >,
    {
        let now = driver.driver_ref().clock().now();
        let this = self.project();
        let liveness::Links {
            pool, addresses, ..
        } = this.links;
        let pool::Connections {
            keys,
            flights,
            slab,
            egress,
            runtime,
            pending,
        } = &mut **pool;
        let state = this.state;
        let target = this.drive.target();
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
                state
                    .liveness
                    .cancel(&slot.control, target, deadline::Kind::Connect);
                let owner = slot.state.owner.attempt();
                let cause = match error {
                    connect::Error::Option(error) => event::ConnectError::Option(error),
                    connect::Error::Connect(error) => event::ConnectError::Connect(error),
                };
                <N::Failure as fail::Fail<'w, 'd, E::Wire, ID, N, S, E::Transport>>::fail(
                    &mut state.controller,
                    &mut state.app,
                    owner,
                    cause,
                    driver.context(),
                );
                drop(close::close_entry::<false, _, _, _, _, _, _>(
                    state,
                    target,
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
            setup::Completion::Cancelled => {
                drop(close::close_entry::<true, _, _, _, _, _, _>(
                    state,
                    target,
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
                drop(close::close_entry::<true, _, _, _, _, _, _>(
                    state,
                    target,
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
        state
            .liveness
            .cancel(&slot.control, target, deadline::Kind::Connect);
        let owner = slot.state.owner.attempt();
        if let Err(failure) = recv.rearm.submit(slot, flights, driver.context()) {
            <N::Failure as fail::Fail<'w, 'd, E::Wire, ID, N, S, E::Transport>>::fail(
                &mut state.controller,
                &mut state.app,
                owner,
                event::ConnectError::Admission(failure),
                driver.context(),
            );
            drop(close::close_entry::<false, _, _, _, _, _, _>(
                state,
                target,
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
        phase::connected(
            state,
            target,
            resident,
            recv,
            addresses,
            this.drive.as_ref().get_ref(),
            owner,
            now,
            flights,
            egress,
            runtime,
            pending,
            turn,
            driver,
        );
        Ok(())
    }
}
