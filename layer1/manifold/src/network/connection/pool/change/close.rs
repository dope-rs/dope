use std::{mem::ManuallyDrop, task::Poll};

use crate::network::connection::event;
use crate::network::wire;
use crate::network::wire::receive::reserve::Kind as _;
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

pub(crate) fn prepare<'a, 'w, 'd: 'w, ID, W, M, C: 'a>(
    control: &mut types::Control<'w, 'd, ID, W>,
    tail: <input::Tail<'w, 'd, W, M> as tail::Store>::Borrow<'_>,
    recv: &mut recv::Borrow<'a, 'd, ID, input::Ingress<W, M>, C>,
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
            control.engine.operations.lifecycle.close();
            if control.terminal.is_pending() {
                break 'prepare None;
            }
            Registration::clear(control.engine.ready_handle().target());
            control.engine.operations.recv.exhaustion().cancel();
        }
        wire::receive::Reserve::<W>::cancel::<ID, C, M::Storage>(
            &recv.storage,
            runtime,
            recv_credit::Id::new(key.target().dispatch()),
        );
        <input::Tail<'w, 'd, W, M> as tail::Store>::clear(tail);
        let engine = &mut control.engine;
        match engine
            .establish
            .cancel(&mut engine.operations.lifecycle.close, driver.context())
        {
            setup::Cancellation::Ready => {}
            setup::Cancellation::Pending => break 'prepare None,
            setup::Cancellation::Retry => {
                break 'prepare Some(control.io().wake_target());
            }
            #[cfg(target_os = "macos")]
            setup::Cancellation::Rejected(cause) => {
                driver.rejected(cause);
                break 'prepare None;
            }
        }
        match <input::Ingress<W, M> as crate::network::connection::pool::recv::storage::raw::Mode>::credit::<C>(&recv.storage)
            .map(recv_credit::Slot::take)
        {
            Some(recv_credit::Take::Ready(wake)) => {
                let rearm = control
                    .engine
                    .operations
                    .recv
                    .resume(true)
                    .is_some_and(duplex::Rearm::is_needed);
                wire::receive::Reserve::<W>::returned::<ID>(wake, runtime);
                if rearm {
                    recv.rearm.queue();
                }
                break 'prepare Some(control.io().wake_target());
            }
            Some(recv_credit::Take::Idle) | None => {}
        }
        if let Some(front) = recv.storage.prepare_pop() {
            match front.pop() {
                event::Completion::Data(..) | event::Completion::Cancelled(_) => {}
                event::Completion::Eof(_) => {
                    if !control.terminal.is_done() {
                        control.recv_eof();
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
                    control.discard();
                    return Err(*done.value());
                }
            }
            break 'prepare Some(control.io().wake_target());
        }
        let operations = &mut control.engine.operations;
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
                        break 'prepare Some(control.io().wake_target());
                    }
                    Err(cause) => match cause {
                        #[cfg(target_os = "macos")]
                        cause => {
                            operations.lifecycle.close.deny_cancel();
                            driver.rejected(cause);
                        }
                    },
                }
            }
            break 'prepare None;
        }
        operations.recv.pause();
        if let Some(retry) = operations.recv.stop_pending(driver) {
            break 'prepare retry.is_needed().then(|| control.io().wake_target());
        }
        return Ok(Poll::Ready(()));
    };
    if !control.send_status().is_waiting() {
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
    if pending.has_waiting() && W::has_send_capacity(runtime) {
        pending.release_send();
    }
}

pub(crate) fn finish_recv<'a, 'w, 'd: 'w, ID, W, S, M, C: 'a>(
    resident: &mut tail::Slot<
        'a,
        ManuallyDrop<types::Connection<'w, 'd, ID, W, S>>,
        ID,
        input::Tail<'w, 'd, W, M>,
    >,
    recv: &mut recv::Borrow<'a, 'd, ID, input::Ingress<W, M>, C>,
    runtime: &mut W::Runtime<'w, 'd, ID>,
    finish: &mut finish::Finish<'_, 'd, impl dope_core::io::Report>,
) where
    ID: Identity + 'w,
    W: wire::Spec + 'w + 'd,
    M: input::Mode<W>,
{
    let key = recv.rearm.key();
    let target = recv_credit::Id::new(key.target().dispatch());
    wire::receive::Reserve::<W>::cancel::<ID, C, M::Storage>(&recv.storage, runtime, target);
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
    let (connection, tail) = tail::Store::bind(resident);
    <input::Tail<'w, 'd, W, M> as tail::Store>::clear(tail);
    let connection = &mut **connection;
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
