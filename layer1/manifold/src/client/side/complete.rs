use dope_core::dope_sys::io::reactor::event::{Connect, Entry, Report, kind};
use std::{convert::Infallible, pin};

use dope_core::{
    Errno,
    driver::{
        life,
        retained::flight,
        route::{self, Identity, table},
        schedule,
    },
    io::{
        event::{Member, net::socket},
        fd::handles,
        transfer,
    },
};
use dope_net::link::egress::data;
use o3::mem::{quota, slot};

use crate::{
    app::env,
    client::{
        app::{self, resume},
        attempt,
        conn::engine::{
            self, liveness,
            ops::{close::Finalize, fail, opens},
            transfer::send::Policy,
        },
        side::{self, mode::Mode, registry},
    },
    network::{conn::oneshot, wire},
};
use liveness::Schedule as _;

pub(in crate::client) trait Complete<'w, 'd: 'w, ID, N, S, E, F>:
    Mode<'d, ID> + liveness::Schedule<'d, ID, <E::Transport as dope_net::Transport>::Prepared> + Sized
where
    ID: Identity + 'd,
    E: env::Spec,
    E::Wire: wire::Spec + 'd,
    N: app::Application<'w, 'd, E::Wire, ID>,
    N::Continuation: resume::Mode<'w, 'd, E::Wire, N, ID>,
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
    engine::Machine<'w, 'd, ID, N, S, E, Self, F>: opens::Phase<'d>,
{
    const COUNT: u8 = if <engine::Machine<'w, 'd, ID, N, S, E, Self, F> as opens::Phase<'d>>::CANCEL
        .is_some()
        || Self::SIDE.is_some()
    {
        5
    } else {
        4
    };

    fn poll<const CANCEL: bool>(
        machine: pin::Pin<&mut engine::Machine<'w, 'd, ID, N, S, E, Self, F>>,
        side: Self::Side,
        turn: schedule::Turn<'_, 'd>,
        driver: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
    );

    fn flush(
        machine: pin::Pin<&mut engine::Machine<'w, 'd, ID, N, S, E, Self, F>>,
        turn: schedule::Turn<'_, 'd>,
        driver: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
    ) {
        machine.flush(turn, driver);
    }

    fn send<'event, K: route::Selection>(
        machine: pin::Pin<&mut engine::Machine<'w, 'd, ID, N, S, E, Self, F>>,
        done: Member<
            'event,
            'd,
            Entry<flight::Complete<'d>, kind::Send, Result<transfer::Len, Errno>>,
            K,
        >,
        turn: schedule::Turn<'_, 'd>,
        driver: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
    ) -> Result<
        (),
        Member<
            'event,
            'd,
            Entry<flight::Complete<'d>, kind::Send, Result<transfer::Len, Errno>>,
            K,
        >,
    > {
        let ((token, result), vacant) = done.take_routed();
        drop(vacant);
        machine.complete(token, result, turn, driver);
        Ok(())
    }

    fn socket(
        machine: pin::Pin<&mut engine::Machine<'w, 'd, ID, N, S, E, Self, F>>,
        done: slot::Occupied<
            '_,
            Entry<
                flight::Complete<'d>,
                kind::Socket,
                Result<handles::CreatedSlot<'d>, socket::Failure>,
            >,
        >,
        turn: schedule::Turn<'_, 'd>,
        driver: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
    ) {
        machine.socket(done, turn, driver);
    }

    fn connect<'event, K: route::Selection>(
        machine: pin::Pin<&mut engine::Machine<'w, 'd, ID, N, S, E, Self, F>>,
        done: Member<
            'event,
            'd,
            Entry<flight::Complete<'d>, kind::Connect, Result<(), Connect>>,
            K,
        >,
        turn: schedule::Turn<'_, 'd>,
        driver: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
    ) -> Result<
        (),
        Member<'event, 'd, Entry<flight::Complete<'d>, kind::Connect, Result<(), Connect>>, K>,
    > {
        machine.try_connect(done, turn, driver)
    }
}

impl<'w, 'd: 'w, ID, N, S, E, F> Complete<'w, 'd, ID, N, S, E, F> for side::Disabled
where
    ID: Identity + 'd,
    E: env::Spec,
    E::Wire: wire::Spec + 'd,
    N: app::Application<'w, 'd, E::Wire, ID>,
    N::Continuation: resume::Mode<'w, 'd, E::Wire, N, ID>,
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
    engine::Machine<'w, 'd, ID, N, S, E, Self, F>: opens::Phase<'d>,
{
    fn poll<const CANCEL: bool>(
        _: pin::Pin<&mut engine::Machine<'w, 'd, ID, N, S, E, Self, F>>,
        side: Infallible,
        _: schedule::Turn<'_, 'd>,
        _: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
    ) {
        match side {}
    }
}

impl<'w, 'd: 'w, ID, N, S, E, I, F> Complete<'w, 'd, ID, N, S, E, F>
    for side::Enabled<&registry::Registry<'d, I, ID>>
where
    ID: Identity + 'd,
    E: env::Spec,
    E::Wire: wire::Spec + 'd,
    N: app::Application<'w, 'd, E::Wire, ID>,
    N::Continuation: resume::Mode<'w, 'd, E::Wire, N, ID>,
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
    engine::Machine<'w, 'd, ID, N, S, E, Self, F>: opens::Phase<'d>,
    I: data::raw::StableOwner<'d> + 'd,
{
    fn poll<const CANCEL: bool>(
        mut machine: pin::Pin<&mut engine::Machine<'w, 'd, ID, N, S, E, Self, F>>,
        _: (),
        turn: schedule::Turn<'_, 'd>,
        driver: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
    ) {
        if CANCEL {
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
                let target = machine.as_ref().get_ref().drive.target();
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
        let now = driver.driver_ref().clock().now();
        let target = machine.as_ref().get_ref().drive.target();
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
                if !machine
                    .as_ref()
                    .project_ref()
                    .state
                    .liveness
                    .io
                    .io
                    .has_retries()
                {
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
        driver: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
    ) {
        let target = machine.as_ref().get_ref().drive.target();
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
        done: Member<
            'event,
            'd,
            Entry<flight::Complete<'d>, kind::Send, Result<transfer::Len, Errno>>,
            K,
        >,
        turn: schedule::Turn<'_, 'd>,
        driver: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
    ) -> Result<
        (),
        Member<
            'event,
            'd,
            Entry<flight::Complete<'d>, kind::Send, Result<transfer::Len, Errno>>,
            K,
        >,
    > {
        let primary = table::Capacity::from(machine.as_ref().project_ref().links.primary);
        if primary.contains(done.get().token().slot()) {
            let ((token, result), vacant) = done.take_routed();
            drop(vacant);
            machine.complete(token, result, turn, driver);
            return Ok(());
        }

        let target = machine.as_ref().get_ref().drive.target();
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
        done: slot::Occupied<
            '_,
            Entry<
                flight::Complete<'d>,
                kind::Socket,
                Result<handles::CreatedSlot<'d>, socket::Failure>,
            >,
        >,
        turn: schedule::Turn<'_, 'd>,
        driver: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
    ) {
        let primary = table::Capacity::from(machine.as_ref().project_ref().links.primary);
        if primary.contains(done.token().slot()) {
            machine.socket(done, turn, driver);
            return;
        }

        let target = machine.as_ref().get_ref().drive.target();
        let liveness = &mut machine.as_mut().project().state.liveness;
        let before = side::Enabled::earliest(liveness);
        // SAFETY: this installed Machine retains its original side pool.
        let step = unsafe { oneshot::raw::Io::new(&mut liveness.io.io, driver) }.socket(done);
        liveness.sync(before, target);
        settle(machine.as_ref().project_ref().state.side.registry, step);
    }

    fn connect<'event, K: route::Selection>(
        mut machine: pin::Pin<&mut engine::Machine<'w, 'd, ID, N, S, E, Self, F>>,
        done: Member<
            'event,
            'd,
            Entry<flight::Complete<'d>, kind::Connect, Result<(), Connect>>,
            K,
        >,
        turn: schedule::Turn<'_, 'd>,
        driver: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
    ) -> Result<
        (),
        Member<'event, 'd, Entry<flight::Complete<'d>, kind::Connect, Result<(), Connect>>, K>,
    > {
        let primary = table::Capacity::from(machine.as_ref().project_ref().links.primary);
        if primary.contains(done.get().token().slot()) {
            return machine.try_connect(done, turn, driver);
        }

        let target = machine.as_ref().get_ref().drive.target();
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
    I: data::raw::StableOwner<'d> + 'd,
{
    if let oneshot::Progress::Complete {
        authority: owner,
        result,
    } = step
    {
        registry.complete(owner, result.map_err(side::Error::Delivery));
    }
}
