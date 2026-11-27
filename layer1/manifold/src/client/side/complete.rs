use std::pin;

use dope_core::{
    driver::{
        life,
        route::{self, Identity, table},
        schedule,
    },
    io::{
        self,
        event::{
            Member,
            net::{connect, send, socket},
        },
    },
};

use crate::{
    app::env,
    client::{
        app, attempt,
        conn::engine::{
            self, liveness,
            ops::{close::Finalize, connect::Connect, fail},
            transfer::{flush::Flush, send::Policy, wakes},
        },
        side::{self, mode::Mode, registry, turn::Turn},
    },
};

pub(in crate::client) trait Complete<'w, 'd: 'w, ID: Identity + 'd, A, S, E>:
    Mode<'d, ID> + Sized
where
    A: app::Receive<'d, ID> + app::Lifecycle<'w, 'd, ID> + app::Scheduling<'d, ID>,
    A::Requests: Policy<'w, 'd, ID, A>,
    S: attempt::Control<'d, E::Transport, ID>,
    E: env::Spec<Wire = A::Wire>,
    E::Transport: dope_net::Transport,
{
    fn cancel(
        _: pin::Pin<&mut engine::Machine<'w, 'd, ID, A, S, E, Self>>,
        _: schedule::Turn<'_, 'd>,
        _: &mut life::Lifecycle<'d, impl io::Report>,
    ) {
    }

    fn submit(
        _: pin::Pin<&mut engine::Machine<'w, 'd, ID, A, S, E, Self>>,
        _: schedule::Turn<'_, 'd>,
        _: &mut life::Lifecycle<'d, impl io::Report>,
    ) {
    }

    fn flush(
        machine: pin::Pin<&mut engine::Machine<'w, 'd, ID, A, S, E, Self>>,
        turn: schedule::Turn<'_, 'd>,
        driver: &mut life::Lifecycle<'d, impl io::Report>,
    ) where
        A::Continuation: Flush<'w, 'd, ID, A, S, E, Self>,
        Self: liveness::Schedule<'d, ID, <E::Transport as dope_net::Transport>::Prepared>,
        A::Failure: fail::Fail<'d, ID, A, S, E::Transport>,
        S::Error: attempt::Report<'d, ID, A>,
        S::Mode: Finalize<'d, ID, A, S, E::Transport>,
    {
        <A::Continuation as Flush<'w, 'd, ID, A, S, E, Self>>::flush(machine, turn, driver);
    }

    fn send<'event, K: route::Selection>(
        machine: pin::Pin<&mut engine::Machine<'w, 'd, ID, A, S, E, Self>>,
        done: Member<'event, 'd, send::Completion<'d>, K>,
        turn: schedule::Turn<'_, 'd>,
        driver: &mut life::Lifecycle<'d, impl io::Report>,
    ) -> Result<(), Member<'event, 'd, send::Completion<'d>, K>>
    where
        engine::Machine<'w, 'd, ID, A, S, E, Self>: wakes::Completion<'d>,
    {
        let (done, vacant) = done.take_routed();
        drop(vacant);
        wakes::Completion::complete(machine, done, turn, driver);
        Ok(())
    }

    fn socket(
        machine: pin::Pin<&mut engine::Machine<'w, 'd, ID, A, S, E, Self>>,
        done: o3::mem::slot::Occupied<'_, socket::Completion<'d>>,
        turn: schedule::Turn<'_, 'd>,
        driver: &mut life::Lifecycle<'d, impl io::Report>,
    ) where
        engine::Machine<'w, 'd, ID, A, S, E, Self>: Connect<'d, ID, A, S, E>,
    {
        Connect::socket(machine, done, turn, driver);
    }

    fn connect<'event, K: route::Selection>(
        machine: pin::Pin<&mut engine::Machine<'w, 'd, ID, A, S, E, Self>>,
        done: Member<'event, 'd, connect::Completion<'d>, K>,
        turn: schedule::Turn<'_, 'd>,
        driver: &mut life::Lifecycle<'d, impl io::Report>,
    ) -> Result<(), Member<'event, 'd, connect::Completion<'d>, K>>
    where
        engine::Machine<'w, 'd, ID, A, S, E, Self>: Connect<'d, ID, A, S, E>,
    {
        Connect::try_connect(machine, done, turn, driver)
    }
}

impl<'w, 'd: 'w, ID: Identity + 'd, A, S, E> Complete<'w, 'd, ID, A, S, E> for side::Disabled
where
    A: app::Receive<'d, ID> + app::Lifecycle<'w, 'd, ID> + app::Scheduling<'d, ID>,
    A::Requests: Policy<'w, 'd, ID, A>,
    S: attempt::Control<'d, E::Transport, ID>,
    E: env::Spec<Wire = A::Wire>,
    E::Transport: dope_net::Transport,
{
}

impl<'w, 'd: 'w, ID: Identity + 'd, A, S, E, I> Complete<'w, 'd, ID, A, S, E>
    for side::Enabled<&registry::Registry<'d, I, ID>>
where
    A: app::Receive<'d, ID> + app::Lifecycle<'w, 'd, ID> + app::Scheduling<'d, ID>,
    A::Requests: Policy<'w, 'd, ID, A>,
    S: attempt::Control<'d, E::Transport, ID>,
    E: env::Spec<Wire = A::Wire>,
    E::Transport: dope_net::Transport,
    I: registry::Intent<'d, ID>,
{
    fn cancel(
        machine: pin::Pin<&mut engine::Machine<'w, 'd, ID, A, S, E, Self>>,
        turn: schedule::Turn<'_, 'd>,
        driver: &mut life::Lifecycle<'d, impl io::Report>,
    ) {
        Turn::new(machine).cancel(turn, driver);
    }

    fn submit(
        machine: pin::Pin<&mut engine::Machine<'w, 'd, ID, A, S, E, Self>>,
        turn: schedule::Turn<'_, 'd>,
        driver: &mut life::Lifecycle<'d, impl io::Report>,
    ) {
        Turn::new(machine).poll(turn, driver);
    }

    fn flush(
        mut machine: pin::Pin<&mut engine::Machine<'w, 'd, ID, A, S, E, Self>>,
        turn: schedule::Turn<'_, 'd>,
        driver: &mut life::Lifecycle<'d, impl io::Report>,
    ) where
        A::Continuation: Flush<'w, 'd, ID, A, S, E, Self>,
        Self: liveness::Schedule<'d, ID, <E::Transport as dope_net::Transport>::Prepared>,
        A::Failure: fail::Fail<'d, ID, A, S, E::Transport>,
        S::Error: attempt::Report<'d, ID, A>,
        S::Mode: Finalize<'d, ID, A, S, E::Transport>,
    {
        let target = machine.as_ref().backoff();
        let this = machine.as_mut().project();
        this.links.liveness.resume_retry(target);
        <A::Continuation as Flush<'w, 'd, ID, A, S, E, Self>>::flush(machine, turn, driver);
    }

    fn send<'event, K: route::Selection>(
        mut machine: pin::Pin<&mut engine::Machine<'w, 'd, ID, A, S, E, Self>>,
        done: Member<'event, 'd, send::Completion<'d>, K>,
        turn: schedule::Turn<'_, 'd>,
        driver: &mut life::Lifecycle<'d, impl io::Report>,
    ) -> Result<(), Member<'event, 'd, send::Completion<'d>, K>>
    where
        engine::Machine<'w, 'd, ID, A, S, E, Self>: wakes::Completion<'d>,
    {
        let primary = table::Capacity::from(machine.as_ref().project_ref().links.primary);
        if !primary.contains(done.get().token().slot()) {
            Turn::new(machine).send(done, driver)
        } else {
            let (done, vacant) = done.take_routed();
            drop(vacant);
            wakes::Completion::complete(machine.as_mut(), done, turn, driver);
            Ok(())
        }
    }

    fn socket(
        mut machine: pin::Pin<&mut engine::Machine<'w, 'd, ID, A, S, E, Self>>,
        done: o3::mem::slot::Occupied<'_, socket::Completion<'d>>,
        turn: schedule::Turn<'_, 'd>,
        driver: &mut life::Lifecycle<'d, impl io::Report>,
    ) where
        engine::Machine<'w, 'd, ID, A, S, E, Self>: Connect<'d, ID, A, S, E>,
    {
        let primary = table::Capacity::from(machine.as_ref().project_ref().links.primary);
        if !primary.contains(done.token().slot()) {
            Turn::new(machine.as_mut()).socket(done, driver);
        } else {
            Connect::socket(machine.as_mut(), done, turn.reborrow(), driver);
        }
    }

    fn connect<'event, K: route::Selection>(
        machine: pin::Pin<&mut engine::Machine<'w, 'd, ID, A, S, E, Self>>,
        done: Member<'event, 'd, connect::Completion<'d>, K>,
        turn: schedule::Turn<'_, 'd>,
        driver: &mut life::Lifecycle<'d, impl io::Report>,
    ) -> Result<(), Member<'event, 'd, connect::Completion<'d>, K>>
    where
        engine::Machine<'w, 'd, ID, A, S, E, Self>: Connect<'d, ID, A, S, E>,
    {
        let primary = table::Capacity::from(machine.as_ref().project_ref().links.primary);
        if !primary.contains(done.get().token().slot()) {
            Turn::new(machine).connect(done, driver)
        } else {
            Connect::try_connect(machine, done, turn, driver)
        }
    }
}
