use std::pin;

use dope_core::{
    Errno,
    driver::{
        life,
        route::{self, Identity, kind, table},
        schedule,
    },
    io::{
        self,
        event::{
            Entry, Member,
            net::{connect, socket},
        },
        transfer,
    },
};
use o3::mem::quota;

use crate::{
    app::env,
    client::{
        app, attempt,
        conn::engine::{
            self, liveness,
            ops::{close::Finalize, fail},
            transfer::send::Policy,
        },
        side::{self, mode::Mode, registry},
    },
    network::{connection::oneshot, wire},
};
use liveness::Schedule as _;

pub(in crate::client) trait Complete<'w, 'd: 'w, ID, N, S, E, F>:
    Mode<'d, ID> + liveness::Schedule<'d, ID, <E::Transport as dope_net::Transport>::Prepared> + Sized
where
    ID: Identity + 'd,
    E: env::Spec,
    E::Wire: wire::Spec + 'd,
    N: app::Application<'w, 'd, E::Wire, ID>,
    N::Continuation: app::resume::Mode<'w, 'd, E::Wire, N, ID>,
    N::Requests: Policy<'w, 'd, E::Wire, ID, N>,
    N::Failure: fail::Fail<'w, 'd, E::Wire, ID, N, S, E::Transport>,
    S: attempt::Control<'d, E::Transport, ID>,
    S::Error: attempt::Report<'w, 'd, E::Wire, ID, N, S::Receipt>,
    S::Mode: Finalize<'w, 'd, E::Wire, ID, N, S, E::Transport>,
    N: app::Connected<'w, 'd, E::Wire, ID, S::Receipt, S::Target>,
    S: attempt::Connected<
            'd,
            E::Transport,
            ID,
            <N as app::Application<'w, 'd, E::Wire, ID>>::Connect,
        >,
{
    fn cancel(
        _: pin::Pin<&mut engine::Machine<'w, 'd, ID, N, S, E, Self, F>>,
        _: schedule::Turn<'_, 'd>,
        _: &mut life::Lifecycle<'d, impl io::Report>,
    ) {
    }

    fn submit(
        _: pin::Pin<&mut engine::Machine<'w, 'd, ID, N, S, E, Self, F>>,
        _: schedule::Turn<'_, 'd>,
        _: &mut life::Lifecycle<'d, impl io::Report>,
    ) {
    }

    fn flush(
        machine: pin::Pin<&mut engine::Machine<'w, 'd, ID, N, S, E, Self, F>>,
        turn: schedule::Turn<'_, 'd>,
        driver: &mut life::Lifecycle<'d, impl io::Report>,
    ) {
        machine.flush(turn, driver);
    }

    fn send<'event, K: route::Selection>(
        machine: pin::Pin<&mut engine::Machine<'w, 'd, ID, N, S, E, Self, F>>,
        done: Member<'event, 'd, Entry<'d, kind::Send, Result<transfer::Len, Errno>>, K>,
        turn: schedule::Turn<'_, 'd>,
        driver: &mut life::Lifecycle<'d, impl io::Report>,
    ) -> Result<(), Member<'event, 'd, Entry<'d, kind::Send, Result<transfer::Len, Errno>>, K>>
    {
        let (done, vacant) = done.take_routed();
        drop(vacant);
        machine.complete(done, turn, driver);
        Ok(())
    }

    fn socket(
        machine: pin::Pin<&mut engine::Machine<'w, 'd, ID, N, S, E, Self, F>>,
        done: o3::mem::slot::Occupied<'_, socket::Completion<'d>>,
        turn: schedule::Turn<'_, 'd>,
        driver: &mut life::Lifecycle<'d, impl io::Report>,
    ) {
        machine.socket(done, turn, driver);
    }

    fn connect<'event, K: route::Selection>(
        machine: pin::Pin<&mut engine::Machine<'w, 'd, ID, N, S, E, Self, F>>,
        done: Member<'event, 'd, connect::Completion<'d>, K>,
        turn: schedule::Turn<'_, 'd>,
        driver: &mut life::Lifecycle<'d, impl io::Report>,
    ) -> Result<(), Member<'event, 'd, connect::Completion<'d>, K>> {
        machine.try_connect(done, turn, driver)
    }
}

impl<'w, 'd: 'w, ID, N, S, E, F> Complete<'w, 'd, ID, N, S, E, F> for side::Disabled
where
    ID: Identity + 'd,
    E: env::Spec,
    E::Wire: wire::Spec + 'd,
    N: app::Application<'w, 'd, E::Wire, ID>,
    N::Continuation: app::resume::Mode<'w, 'd, E::Wire, N, ID>,
    N::Requests: Policy<'w, 'd, E::Wire, ID, N>,
    N::Failure: fail::Fail<'w, 'd, E::Wire, ID, N, S, E::Transport>,
    S: attempt::Control<'d, E::Transport, ID>,
    S::Error: attempt::Report<'w, 'd, E::Wire, ID, N, S::Receipt>,
    S::Mode: Finalize<'w, 'd, E::Wire, ID, N, S, E::Transport>,
    N: app::Connected<'w, 'd, E::Wire, ID, S::Receipt, S::Target>,
    S: attempt::Connected<
            'd,
            E::Transport,
            ID,
            <N as app::Application<'w, 'd, E::Wire, ID>>::Connect,
        >,
{
}

impl<'w, 'd: 'w, ID, N, S, E, I, F> Complete<'w, 'd, ID, N, S, E, F>
    for side::Enabled<&registry::Registry<'d, I, ID>>
where
    ID: Identity + 'd,
    E: env::Spec,
    E::Wire: wire::Spec + 'd,
    N: app::Application<'w, 'd, E::Wire, ID>,
    N::Continuation: app::resume::Mode<'w, 'd, E::Wire, N, ID>,
    N::Requests: Policy<'w, 'd, E::Wire, ID, N>,
    N::Failure: fail::Fail<'w, 'd, E::Wire, ID, N, S, E::Transport>,
    S: attempt::Control<'d, E::Transport, ID>,
    S::Error: attempt::Report<'w, 'd, E::Wire, ID, N, S::Receipt>,
    S::Mode: Finalize<'w, 'd, E::Wire, ID, N, S, E::Transport>,
    N: app::Connected<'w, 'd, E::Wire, ID, S::Receipt, S::Target>,
    S: attempt::Connected<
            'd,
            E::Transport,
            ID,
            <N as app::Application<'w, 'd, E::Wire, ID>>::Connect,
        >,
    I: dope_net::link::egress::data::raw::StableOwner<'d> + 'd,
{
    fn cancel(
        mut machine: pin::Pin<&mut engine::Machine<'w, 'd, ID, N, S, E, Self, F>>,
        turn: schedule::Turn<'_, 'd>,
        driver: &mut life::Lifecycle<'d, impl io::Report>,
    ) {
        loop {
            let admit = machine
                .as_ref()
                .project_ref()
                .state
                .side
                .registry
                .take_cancel(turn.reborrow().maint());
            let stop = match admit {
                quota::Admission::Item(stop) => stop,
                quota::Admission::Empty | quota::Admission::Exhausted => return,
            };
            let local = stop.target().key().lane();
            let target = machine.as_ref().backoff();
            let liveness = &mut machine.as_mut().project().state.liveness;
            let before = side::Enabled::earliest(liveness);
            let done = liveness.io.io.try_cancel(local, driver);
            liveness.sync(before, target);
            let done = match done {
                Ok(done) => done,
                Err(cause) => {
                    machine
                        .as_ref()
                        .project_ref()
                        .state
                        .side
                        .registry
                        .fail_cancel(stop, cause);
                    continue;
                }
            };
            let ticket = match done {
                oneshot::Progress::Complete {
                    authority: owner, ..
                } => Some(owner),
                oneshot::Progress::Idle | oneshot::Progress::Pending => None,
            };
            machine
                .as_mut()
                .project()
                .state
                .side
                .registry
                .end_cancel(stop, ticket);
        }
    }

    fn submit(
        mut machine: pin::Pin<&mut engine::Machine<'w, 'd, ID, N, S, E, Self, F>>,
        turn: schedule::Turn<'_, 'd>,
        driver: &mut life::Lifecycle<'d, impl io::Report>,
    ) {
        let now = driver.driver_ref().clock().now();
        let target = machine.as_ref().backoff();
        let retry = machine
            .as_mut()
            .project()
            .state
            .liveness
            .retry_ready(now, target)
            .is_ready();
        if retry {
            let registry = machine.as_ref().project_ref().state.side.registry;
            registry.retry(turn.maint());
            if registry.pending().deferred {
                return;
            }
        }
        loop {
            let admit = {
                let this = machine.as_mut().project();
                this.state.side.registry.submit(
                    this.links,
                    &mut this.state.liveness,
                    turn.reborrow().app(),
                    target,
                    driver.context(),
                )
            };
            match admit {
                quota::Admission::Item(result) => {
                    if result.is_err() {
                        machine
                            .as_mut()
                            .project()
                            .state
                            .liveness
                            .defer_retry(now, target);
                    }
                }
                quota::Admission::Empty | quota::Admission::Exhausted => break,
            }
        }
        if retry {
            loop {
                let Some(lease) = turn.reborrow().maint().lease() else {
                    break;
                };
                if !machine.as_ref().project_ref().state.liveness.has_retries() {
                    break;
                }
                let result = {
                    let liveness = &mut machine.as_mut().project().state.liveness;
                    let before = side::Enabled::earliest(liveness);
                    // SAFETY: this installed Machine retains its original side pool.
                    let result =
                        unsafe { oneshot::raw::Io::new(&mut liveness.io.io, driver) }.retry_one();
                    liveness.sync(before, target);
                    result
                };
                let () = lease.into_parts().1;
                match result {
                    Ok(done) => settle(machine.as_ref().project_ref().state.side.registry, done),
                    Err(_) => {
                        machine
                            .as_mut()
                            .project()
                            .state
                            .liveness
                            .defer_retry(now, target);
                        break;
                    }
                }
            }
        }
        let this = machine.as_mut().project();
        this.state
            .liveness
            .finish_retry(this.state.side.registry.pending().deferred, target);
    }

    fn flush(
        mut machine: pin::Pin<&mut engine::Machine<'w, 'd, ID, N, S, E, Self, F>>,
        turn: schedule::Turn<'_, 'd>,
        driver: &mut life::Lifecycle<'d, impl io::Report>,
    ) {
        let target = machine.as_ref().backoff();
        machine
            .as_mut()
            .project()
            .state
            .liveness
            .resume_retry(target);
        machine.flush(turn, driver);
    }

    fn send<'event, K: route::Selection>(
        mut machine: pin::Pin<&mut engine::Machine<'w, 'd, ID, N, S, E, Self, F>>,
        done: Member<'event, 'd, Entry<'d, kind::Send, Result<transfer::Len, Errno>>, K>,
        turn: schedule::Turn<'_, 'd>,
        driver: &mut life::Lifecycle<'d, impl io::Report>,
    ) -> Result<(), Member<'event, 'd, Entry<'d, kind::Send, Result<transfer::Len, Errno>>, K>>
    {
        let primary = table::Capacity::from(machine.as_ref().project_ref().links.primary);
        if primary.contains(done.get().token().slot()) {
            let (done, vacant) = done.take_routed();
            drop(vacant);
            machine.complete(done, turn, driver);
            return Ok(());
        }

        let target = machine.as_ref().backoff();
        let liveness = &mut machine.as_mut().project().state.liveness;
        let before = side::Enabled::earliest(liveness);
        // SAFETY: this installed Machine retains its original side pool.
        let step = unsafe { oneshot::raw::Io::new(&mut liveness.io.io, driver) }.send(done);
        liveness.sync(before, target);
        settle(machine.as_ref().project_ref().state.side.registry, step?);
        Ok(())
    }

    fn socket(
        mut machine: pin::Pin<&mut engine::Machine<'w, 'd, ID, N, S, E, Self, F>>,
        done: o3::mem::slot::Occupied<'_, socket::Completion<'d>>,
        turn: schedule::Turn<'_, 'd>,
        driver: &mut life::Lifecycle<'d, impl io::Report>,
    ) {
        let primary = table::Capacity::from(machine.as_ref().project_ref().links.primary);
        if primary.contains(done.token().slot()) {
            machine.socket(done, turn, driver);
            return;
        }

        let target = machine.as_ref().backoff();
        let liveness = &mut machine.as_mut().project().state.liveness;
        let before = side::Enabled::earliest(liveness);
        // SAFETY: this installed Machine retains its original side pool.
        let step = unsafe { oneshot::raw::Io::new(&mut liveness.io.io, driver) }.socket(done);
        liveness.sync(before, target);
        settle(machine.as_ref().project_ref().state.side.registry, step);
    }

    fn connect<'event, K: route::Selection>(
        mut machine: pin::Pin<&mut engine::Machine<'w, 'd, ID, N, S, E, Self, F>>,
        done: Member<'event, 'd, connect::Completion<'d>, K>,
        turn: schedule::Turn<'_, 'd>,
        driver: &mut life::Lifecycle<'d, impl io::Report>,
    ) -> Result<(), Member<'event, 'd, connect::Completion<'d>, K>> {
        let primary = table::Capacity::from(machine.as_ref().project_ref().links.primary);
        if primary.contains(done.get().token().slot()) {
            return machine.try_connect(done, turn, driver);
        }

        let target = machine.as_ref().backoff();
        let liveness = &mut machine.as_mut().project().state.liveness;
        let before = side::Enabled::earliest(liveness);
        // SAFETY: this installed Machine retains its original side pool.
        let step = unsafe { oneshot::raw::Io::new(&mut liveness.io.io, driver) }.connect(done);
        liveness.sync(before, target);
        settle(machine.as_ref().project_ref().state.side.registry, step?);
        Ok(())
    }
}

fn settle<'d, ID, I>(
    registry: &registry::Registry<'d, I, ID>,
    step: oneshot::Progress<side::Ticket<'d, ID>>,
) where
    ID: Identity,
    I: dope_net::link::egress::data::raw::StableOwner<'d> + 'd,
{
    if let oneshot::Progress::Complete {
        authority: owner,
        result,
    } = step
    {
        registry.complete(owner, result.map_err(side::Error::Delivery));
    }
}
