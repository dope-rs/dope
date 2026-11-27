use std::{mem::ManuallyDrop, task::Poll};

use crate::network::connection::event;
use crate::network::wire;
use crate::network::wire::send;
use dope_core::driver::{
    self,
    life::finish,
    receive::{Absent, Registration, credit as recv_credit},
    retained::flight::cancel,
    route::Identity,
};

use crate::network::connection::{
    duplex,
    pool::{
        pending,
        recv::{
            self, input,
            storage::{queue::Ops as _, tail},
        },
    },
    setup,
    slot::types,
};

pub(crate) enum Kind {
    Opening,
    Connected,
}

pub(crate) fn prepare<'a, 'w, 'd: 'w, ID, W, S, M>(
    resident: &mut tail::Slot<
        'a,
        ManuallyDrop<types::Connection<'w, 'd, ID, W, S>>,
        ID,
        input::Tail<'w, 'd, W, M>,
    >,
    recv: &mut recv::Borrow<'a, 'd, ID, M::Ingress, input::Receipt<W, M>>,
    runtime: &mut W::Runtime<'w, 'd, ID>,
    pending: &pending::Queue<'d, ID>,
    driver: &mut driver::life::Lifecycle<'d, impl dope_core::io::Report>,
) -> Result<Poll<()>, dope_core::Errno>
where
    ID: Identity + 'w,
    W: wire::Spec + 'w + 'd,
    M: input::Mode<W>,
{
    let key = recv.rearm.key();
    let retry = 'prepare: {
        {
            let connection = &mut **resident.get_mut();
            connection.control.engine.operations.lifecycle.close();
            if connection.control.terminal.is_pending() {
                break 'prepare None;
            }
            Registration::clear(connection.control.engine.ready_handle().target());
            connection
                .control
                .engine
                .operations
                .recv
                .exhaustion()
                .cancel();
        }
        <M::Ingress as input::Dispatch<W>>::cancel::<ID, input::Receipt<W, M>>(
            &recv.storage,
            runtime,
            recv_credit::Id::new(key.target().dispatch()),
        );
        tail::Store::clear(resident);
        let connection = &mut **resident.get_mut();
        let engine = &mut connection.control.engine;
        match engine
            .establish
            .cancel(&mut engine.operations.lifecycle.close, driver.context())
        {
            setup::Cancellation::Ready => {}
            setup::Cancellation::Pending => break 'prepare None,
            setup::Cancellation::Retry => {
                break 'prepare Some(connection.io().wake_target());
            }
            setup::Cancellation::Rejected(cause) => {
                driver.rejected(cause);
                break 'prepare None;
            }
        }
        match <M::Ingress as input::Dispatch<W>>::credit::<input::Receipt<W, M>>(&recv.storage)
            .map(recv_credit::Slot::take)
        {
            Some(recv_credit::Take::Ready(wake)) => {
                let rearm = connection
                    .control
                    .engine
                    .operations
                    .recv
                    .resume(true)
                    .is_some_and(duplex::Rearm::is_needed);
                <M::Ingress as input::Dispatch<W>>::returned(wake, runtime);
                if rearm {
                    recv.rearm.queue();
                }
                break 'prepare Some(connection.io().wake_target());
            }
            Some(recv_credit::Take::Idle) | None => {}
        }
        if let Some(front) = recv.storage.prepare_pop() {
            match front.pop() {
                event::Completion::Data(..) | event::Completion::Cancelled(_) => {}
                event::Completion::Eof(_) => {
                    if !connection.terminal.is_done() {
                        connection.recv_eof();
                    }
                }
                event::Completion::Exhausted(done) => driver.receive_result(
                    done.token(),
                    done.flow(),
                    Err(dope_core::Errno::NO_BUFFER_SPACE),
                ),
                event::Completion::Starved(done) => {
                    driver.receive_result(done.token(), done.flow(), Err((*done.value()).into()))
                }
                event::Completion::Failed(done) => {
                    connection.discard();
                    return Err(*done.value());
                }
            }
            break 'prepare Some(connection.io().wake_target());
        }
        let operations = &mut connection.control.engine.operations;
        if let Some(flight) = operations.sending.flight_mut() {
            if operations.lifecycle.close.is_discarded() && operations.lifecycle.close.can_cancel()
            {
                match flight.try_stop(driver.context()) {
                    Ok(
                        cancel::Outcome::Submitted
                        | cancel::Outcome::Queued
                        | cancel::Outcome::Completed,
                    ) => {
                        operations.lifecycle.close.mark_cancel();
                    }
                    Ok(cancel::Outcome::Deferred) => {
                        break 'prepare Some(connection.io().wake_target());
                    }
                    Err(cause) => {
                        operations.lifecycle.close.deny_cancel();
                        driver.rejected(cause);
                    }
                }
            }
            break 'prepare None;
        }
        operations.recv.pause();
        if let Some(retry) = operations.recv.stop_pending(driver) {
            break 'prepare retry.is_needed().then(|| connection.io().wake_target());
        }
        return Ok(Poll::Ready(()));
    };
    let source = &resident.get().control;
    if !source.send_status().is_waiting() {
        pending.bound(key).wait_send(false);
    }
    release_send::<ID, W>(pending, runtime);
    if let Some(retry) = retry {
        retry.wake();
    }
    Ok(Poll::Pending)
}

pub(crate) fn release_send<'w, 'd: 'w, ID, W>(
    pending: &pending::Queue<'d, ID>,
    runtime: &W::Runtime<'w, 'd, ID>,
) where
    ID: Identity + 'w,
    W: wire::Spec + 'w + 'd,
{
    if pending.has_waiting() && <W::Send as send::Policy<W>>::has_capacity(runtime) {
        pending.release_send();
    }
}

pub(crate) fn finish_recv<'a, 'w, 'd: 'w, ID, W, S, M>(
    resident: &mut tail::Slot<
        'a,
        ManuallyDrop<types::Connection<'w, 'd, ID, W, S>>,
        ID,
        input::Tail<'w, 'd, W, M>,
    >,
    recv: &mut recv::Borrow<'a, 'd, ID, M::Ingress, input::Receipt<W, M>>,
    runtime: &mut W::Runtime<'w, 'd, ID>,
    finish: &mut finish::Finish<'_, 'd, impl dope_core::io::Report>,
) where
    ID: Identity + 'w,
    W: wire::Spec + 'w + 'd,
    M: input::Mode<W>,
{
    let key = recv.rearm.key();
    let target = recv_credit::Id::new(key.target().dispatch());
    <M::Ingress as input::Dispatch<W>>::cancel::<ID, input::Receipt<W, M>>(
        &recv.storage,
        runtime,
        target,
    );
    while let Some(front) = recv.storage.prepare_pop() {
        match front.pop() {
            event::Completion::Data(..) => {}
            event::Completion::Eof(done) => finish.receive_result(
                done.token(),
                done.flow(),
                Ok(dope_core::io::transfer::Len::ZERO),
            ),
            event::Completion::Cancelled(done) => {
                finish.receive_result(done.token(), done.flow(), Err(dope_core::Errno::CANCELED))
            }
            event::Completion::Exhausted(done) => finish.receive_result(
                done.token(),
                done.flow(),
                Err(dope_core::Errno::NO_BUFFER_SPACE),
            ),
            event::Completion::Starved(done) => {
                finish.receive_result(done.token(), done.flow(), Err((*done.value()).into()))
            }
            event::Completion::Failed(done) => {
                finish.receive_result(done.token(), done.flow(), Err(*done.value()))
            }
        }
    }
    tail::Store::clear(resident);
    let connection = &mut **resident.get_mut();
    let target = connection.control.engine.ready_handle().target();
    match Registration::try_acquire(target) {
        Ok(registration) => registration.retire(),
        Err(Absent) => connection
            .control
            .engine
            .operations
            .recv
            .exhaustion()
            .cancel(),
    }
}
