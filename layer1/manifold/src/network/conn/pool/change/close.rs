use dope_core::dope_sys::engine::admit;
use dope_core::dope_sys::io::reactor::event::Report;
use std::{mem::ManuallyDrop, task::Poll};

use crate::network::conn::event::Completion;
use crate::network::wire;
use crate::network::wire::receive::{
    Policy,
    reserve::{self, Kind as _},
};
use dope_core::driver::{
    life::{self, finish},
    receive::{
        Absent, Registration,
        credit::{Id, Slot, Take},
    },
    retained::flight::cancel::Outcome,
    route::Identity,
};
use dope_core::{Errno, io::transfer::Len};

use crate::network::conn::{
    Rearm,
    pool::{
        pending,
        recv::{
            self, input,
            storage::{self, queue::Ops as _, tail},
        },
    },
    slot::{recv::Capture, types},
};

pub(crate) enum Kind {
    Opening,
    Connected,
}

pub(crate) fn prepare<'a, 'w, 'd: 'w, ID, W, M, C: 'a>(
    control: &mut types::Control<'w, 'd, ID, W>,
    tail: <<<M as input::Mode<W>>::Kind as input::Kind<W>>::Tail<'w, 'd> as tail::Store>::Borrow<
        '_,
    >,
    recv: &mut recv::Borrow<
        'a,
        'd,
        ID,
        <<<W as wire::Spec>::Receive as Policy<W>>::Reserve as reserve::Kind<W>>::Store<
            <M as input::Mode<W>>::Storage,
        >,
        C,
    >,
    runtime: &mut W::Runtime<'w, 'd, ID>,
    pending: &pending::Queue<'d, ID>,
    driver: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
) -> Result<Poll<()>, Errno>
where
    ID: Identity + 'w,
    W: wire::Spec + 'w + 'd,
    M: input::Mode<W>,
{
    let key = recv.rearm.key();
    let retry = 'prepare: {
        {
            control.engine.lifecycle.close();
            if control.terminal.is_pending() {
                break 'prepare None;
            }
            Registration::clear(control.engine.ready_handle().target());
            control.engine.recv.arm.cancel();
        }
        <<W as wire::Spec>::Receive as Policy<W>>::Reserve::cancel::<ID, C, M::Storage>(
            &recv.storage,
            runtime,
            Id::new(key.target().dispatch()),
        );
        if let Some(tail) = tail.into_iter().next() {
            tail.clear();
        }
        let engine = &mut control.engine;
        match engine
            .establish
            .cancel(&mut engine.lifecycle.close, driver.context())
        {
            Ok(Poll::Ready(())) => {}
            Ok(Poll::Pending) => break 'prepare None,
            Err(admit::Error::Full(_)) => {
                break 'prepare Some(control.io().wake_target());
            }
            Err(admit::Error::Rejected(ref cause)) => {
                driver.rejected(cause);
                break 'prepare None;
            }
        }
        match <<<<W as wire::Spec>::Receive as Policy<W>>::Reserve as reserve::Kind<W>>::Store<
            <M as input::Mode<W>>::Storage,
        > as storage::raw::Mode>::credit::<C>(&recv.storage)
        .map(Slot::take)
        {
            Some(Take::Ready(wake)) => {
                let rearm = control
                    .engine
                    .recv
                    .resume(true)
                    .is_some_and(Rearm::is_needed);
                <<W as wire::Spec>::Receive as Policy<W>>::Reserve::returned::<ID>(wake, runtime);
                if rearm {
                    recv.rearm.queue();
                }
                break 'prepare Some(control.io().wake_target());
            }
            Some(Take::Idle) | None => {}
        }
        if let Some(front) = recv.storage.prepare_pop() {
            match front.pop() {
                Completion::Data(..) | Completion::Cancelled(_) => {}
                Completion::Eof(_) => {
                    if !control.terminal.is_done() && !control.terminal.is_read_done() {
                        <<W::Receive as Policy<W>>::Eof as Capture<W>>::capture(control);
                    }
                }
                Completion::Exhausted(done) => {
                    driver.received(done.token(), done.flow(), Err(Errno::NO_BUFFER_SPACE))
                }
                Completion::Starved(done) => {
                    driver.received(done.token(), done.flow(), Err((*done.data()).into()))
                }
                Completion::Failed(done) => {
                    control.discard();
                    return Err(*done.data());
                }
            }
            break 'prepare Some(control.io().wake_target());
        }
        let engine = &mut control.engine;
        if let Some(active) = engine.active.get_mut() {
            if engine.lifecycle.close.is_discarded() && engine.lifecycle.close.can_cancel() {
                match active.flight.try_stop(driver.context()) {
                    Ok(Outcome::Submitted | Outcome::Queued | Outcome::Completed) => {
                        engine.lifecycle.close.mark_cancel();
                    }
                    Ok(Outcome::Deferred) => {
                        break 'prepare Some(control.io().wake_target());
                    }
                    Err(ref cause) => {
                        engine.lifecycle.close.deny_cancel();
                        driver.rejected(cause);
                    }
                }
            }
            break 'prepare None;
        }
        engine.recv.pause();
        if let Some(retry) = engine.recv.stop_pending(driver) {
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
    if pending.has_waiting() && W::has_capacity(runtime) {
        pending.release_send();
    }
}

pub(crate) fn finish_recv<'a, 'w, 'd: 'w, ID, W, S, M, C: 'a>(
    resident: &mut tail::Slot<
        'a,
        ManuallyDrop<types::Entry<'w, 'd, ID, W, S>>,
        ID,
        <<M as input::Mode<W>>::Kind as input::Kind<W>>::Tail<'w, 'd>,
    >,
    recv: &mut recv::Borrow<
        'a,
        'd,
        ID,
        <<<W as wire::Spec>::Receive as Policy<W>>::Reserve as reserve::Kind<W>>::Store<
            <M as input::Mode<W>>::Storage,
        >,
        C,
    >,
    runtime: &mut W::Runtime<'w, 'd, ID>,
    finish: &mut finish::Finish<'_, 'd, impl Report<Event = crate::Reported>>,
) where
    ID: Identity + 'w,
    W: wire::Spec + 'w + 'd,
    M: input::Mode<W>,
{
    let key = recv.rearm.key();
    let target = Id::new(key.target().dispatch());
    <<W as wire::Spec>::Receive as Policy<W>>::Reserve::cancel::<ID, C, M::Storage>(
        &recv.storage,
        runtime,
        target,
    );
    while let Some(front) = recv.storage.prepare_pop() {
        match front.pop() {
            Completion::Data(..) => {}
            Completion::Eof(done) => finish.received(done.token(), done.flow(), Ok(Len::ZERO)),
            Completion::Cancelled(done) => {
                finish.received(done.token(), done.flow(), Err(Errno::CANCELED))
            }
            Completion::Exhausted(done) => {
                finish.received(done.token(), done.flow(), Err(Errno::NO_BUFFER_SPACE))
            }
            Completion::Starved(done) => {
                finish.received(done.token(), done.flow(), Err((*done.data()).into()))
            }
            Completion::Failed(done) => {
                finish.received(done.token(), done.flow(), Err(*done.data()))
            }
        }
    }
    let (conn, tail) = tail::Store::bind(resident);
    if let Some(tail) = tail.into_iter().next() {
        tail.clear();
    }
    let conn = &mut **conn;
    let target = conn.control.engine.ready_handle().target();
    match Registration::try_acquire(target) {
        Ok(entry) => entry.retire(),
        Err(Absent) => conn.control.engine.recv.arm.cancel(),
    }
}
