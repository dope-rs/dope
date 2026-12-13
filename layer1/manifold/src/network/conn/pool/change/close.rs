use crate::network::conn::Cause;
use crate::network::conn::setup::Native;
use dope_core::dope_sys::engine::admit;
use dope_core::dope_sys::io::reactor::event::Report;
use std::{ops::Deref, task::Poll};

use crate::network::conn::event::{Buffered, Completion, Deferred};
use crate::network::wire::{
    self,
    receive::{Policy, reserve::Kind as _},
};
use dope_core::driver::{
    self,
    life::{self, finish},
    receive::credit::{Id, Slot, Take},
    retained::flight,
    route::{Identity, indices::SlotIndex},
};
use dope_core::{Errno, io::transfer::Len};

use crate::network::conn::{
    Rearm,
    pool::{
        self, change, pending,
        recv::{
            self, input,
            storage::{self, queue::Ops as _, tail},
        },
    },
    slot::{recv::Capture, transmit, types::Access as _},
    state::Ownership,
};

pub(crate) fn prepare<'p, 'a, 'w, 'd: 'w, ID, W, M, C: 'a, N: Native<'d>>(
    control: &'p mut crate::Control<'w, 'd, ID, W, N>,
    tail: <pool::Tail<'w, 'd, ID, W, M> as tail::Store>::Borrow<'_>,
    recv: &mut pool::Receive<'a, 'd, ID, W, M, C>,
    runtime: &mut W::Runtime<'w, 'd, ID>,
    pending: &pending::Queue<'d, ID>,
    driver: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
) -> Result<Poll<Ready<'p, 'w, 'd, ID, W, N>>, Errno>
where
    ID: Identity + 'w,
    W: wire::Spec + 'w + 'd,
    M: input::Mode<W>,
{
    let key = recv.rearm.key();
    let retry = 'prepare: {
        let (native, (_, fields)) = control;
        fields.engine.lifecycle.close(Cause::Handler);
        if fields.terminal.is_pending() {
            break 'prepare None;
        }
        let receiver = native.receiver();
        fields.engine.recv.arm.clear(receiver);
        <<W as wire::Spec>::Receive as Policy<W>>::Reserve::cancel::<ID, C, M::Storage>(
            &recv.storage,
            runtime,
            Id::new(key.target().dispatch()),
        );
        if let Some(tail) = tail.into_iter().next() {
            tail.clear();
        }
        let engine = &mut fields.engine;
        let receiver = match native.cancel(receiver, &mut engine.lifecycle.close, driver.context())
        {
            Ok(Poll::Ready(saved)) => saved,
            Ok(Poll::Pending) => break 'prepare None,
            Err(admit::Error::Full(_)) => {
                break 'prepare Some(native.wake_target());
            }
            Err(admit::Error::Rejected(ref cause)) => {
                driver.rejected(cause);
                break 'prepare None;
            }
        };
        match <pool::Store<W, M> as storage::Mode>::credit::<C>(&recv.storage).map(Slot::take) {
            Some(Take::Ready(wake)) => {
                let rearm = engine.recv.resume(true).is_some_and(Rearm::is_needed);
                <<W as wire::Spec>::Receive as Policy<W>>::Reserve::returned::<ID>(wake, runtime);
                if rearm {
                    recv.rearm.queue();
                }
                break 'prepare Some(native.wake_target());
            }
            Some(Take::Idle) | None => {}
        }
        if let Some(front) = recv.storage.prepare_pop() {
            if let Completion::Control(Buffered(token, flow, kind)) = front.pop() {
                match kind {
                    Deferred::Cancelled => {}
                    Deferred::Eof => {
                        if !fields.terminal.is_done() && !fields.terminal.is_read_done() {
                            <<W::Receive as Policy<W>>::Eof as Capture<W>>::capture(control);
                        }
                    }
                    Deferred::Exhausted(_) => {
                        driver.received(token, flow, Err(Errno::NO_BUFFER_SPACE))
                    }
                    Deferred::Starved(cause) => driver.received(token, flow, Err(cause.into())),
                    Deferred::Failed(cause) => {
                        control.discard(Cause::transport(cause));
                        return Err(cause);
                    }
                }
            }
            break 'prepare Some(control.0.wake_target());
        }
        if let Some(active) = engine.active.get_mut() {
            if engine.lifecycle.close.is_discarded() && engine.lifecycle.close.can_cancel() {
                match active.flight.try_cancel(driver.context()) {
                    Ok(_) => {
                        engine.lifecycle.close.mark_cancel();
                    }
                    Err(admit::Error::Full(_)) => {
                        break 'prepare Some(native.wake_target());
                    }
                    Err(admit::Error::Rejected(ref cause)) => {
                        engine.lifecycle.close.deny_cancel();
                        driver.rejected(cause);
                    }
                }
            }
            break 'prepare None;
        }
        engine.recv.pause();
        if let Some(retry) = engine.recv.stop_pending(driver) {
            break 'prepare retry.is_needed().then(|| native.wake_target());
        }
        return Ok(Poll::Ready(Ready { control, receiver }));
    };
    if !control.send_status().is_waiting() {
        pending.bound(key).wait_send::<W>(false);
    }
    release_send::<ID, W>(pending, runtime);
    if let Some(retry) = retry {
        retry.wake();
    }
    Ok(Poll::Pending)
}

pub(crate) struct Ready<'p, 'w, 'd: 'w, ID: Identity + 'w, W: wire::Spec + 'w, N: Native<'d>> {
    control: &'p mut crate::Control<'w, 'd, ID, W, N>,
    receiver: N::Saved,
}

impl<'w, 'd: 'w, ID: Identity + 'w, W: wire::Spec + 'w, N: Native<'d>> Deref
    for Ready<'_, 'w, 'd, ID, W, N>
{
    type Target = crate::Control<'w, 'd, ID, W, N>;

    fn deref(&self) -> &Self::Target {
        self.control
    }
}

impl<'w, 'd: 'w, ID: Identity + 'w, W: wire::Spec + 'w, N: Native<'d>> Ready<'_, 'w, 'd, ID, W, N> {
    pub(crate) fn seal(
        &mut self,
        flights: &flight::raw::Slots<'d, ID>,
        driver: &mut driver::Local<'d>,
    ) -> transmit::Finalize<()> {
        transmit::seal(self.control, flights, driver)
    }

    pub(crate) fn release(&mut self) {
        let (_, (_, fields)) = self.control;
        fields.engine.lifecycle.close.owner = Ownership::Released;
    }

    pub(crate) fn withdraw<'a, P: storage::Mode, R: 'a>(
        self,
        mut recv: recv::Borrow<'a, 'd, ID, P, R>,
    ) -> change::Closed<'d, ID, N, P::Bound<'a, 'd, R>>
    where
        'd: 'a,
    {
        recv.rearm.remove();
        change::Closed {
            receiver: self.receiver,
            key: recv.rearm.key(),
            storage: recv.storage,
        }
    }
}

pub(crate) fn release_send<'w, 'd: 'w, ID, W>(
    pending: &pending::Queue<'d, ID>,
    runtime: &W::Runtime<'w, 'd, ID>,
) where
    ID: Identity + 'w,
    W: wire::Spec + 'w + 'd,
{
    if W::SEND_CAN_WAIT && pending.has_waiting() && W::has_capacity(runtime) {
        pending.release_send();
    }
}

pub(crate) fn finish_recv<'a, 'w, 'd: 'w, ID, W, S, M, C: 'a, N: Native<'d>>(
    slab: &'a mut pool::Resident<'w, 'd, ID, W, S, M, C, N>,
    index: SlotIndex,
    runtime: &mut W::Runtime<'w, 'd, ID>,
    finish: &mut finish::Finish<'_, 'd, impl Report<Event = crate::Reported>>,
) -> Option<pool::Selected<'a, 'w, 'd, ID, W, S, M, C, N>>
where
    ID: Identity + 'w,
    W: wire::Spec + 'w + 'd,
    M: input::Mode<W>,
{
    let (mut resident, mut recv) = storage::Row::at(slab, index)?;
    let key = recv.rearm.key();
    let target = Id::new(key.target().dispatch());
    <<W as wire::Spec>::Receive as Policy<W>>::Reserve::cancel::<ID, C, M::Storage>(
        &recv.storage,
        runtime,
        target,
    );
    while let Some(front) = recv.storage.prepare_pop() {
        if let Completion::Control(Buffered(token, flow, kind)) = front.pop() {
            let result = match kind {
                Deferred::Eof => Ok(Len::ZERO),
                Deferred::Cancelled => Err(Errno::CANCELED),
                Deferred::Exhausted(_) => Err(Errno::NO_BUFFER_SPACE),
                Deferred::Starved(cause) => Err(cause.into()),
                Deferred::Failed(cause) => Err(cause),
            };
            finish.received(token, flow, result);
        }
    }
    let (conn, tail) = tail::Store::bind(&mut resident);
    if let Some(tail) = tail.into_iter().next() {
        tail.clear();
    }
    let ((native, (_, fields)), _) = conn;
    fields.engine.recv.arm.clear(native.receiver());
    Some((resident, recv))
}
