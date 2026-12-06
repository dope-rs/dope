use crate::network::conn::slot::transmit::outcome::Progress;
use crate::network::conn::{Source, Submission, slot::types, state};
use crate::network::wire::{self, terminal};
use dope_core::driver::{
    self,
    retained::flight,
    route::{self, Identity},
};
use std::task;

pub(in crate::network::conn) fn submit_pending<'w, 'd: 'w, ID, W>(
    slot: &mut types::Control<'w, 'd, ID, W>,
    slots: &flight::raw::Slots<'d, ID>,
    driver: &mut driver::Local<'d>,
    target: route::Target<'d, ID>,
    source: Source,
) -> Progress
where
    ID: Identity + 'w,
    W: wire::Spec + 'w,
{
    if slot.engine.lifecycle.close.is_discarded() {
        return Progress::Idle;
    }
    let handle = slot.engine.establish.ready_handle();
    let end = match slot.terminal.send(&mut slot.engine.recv, handle) {
        terminal::Admission::Open(end) => end,
        terminal::Admission::Closed => return Progress::Idle,
    };
    let Some(fd) = slot.engine.establish.fd() else {
        return Progress::Idle;
    };
    let Some(active) = slot.engine.active.vacant() else {
        return Progress::Idle;
    };
    match slot.engine.lifecycle.close.check_seal() {
        state::Seal::Ready => {}
        state::Seal::Missing | state::Seal::Duplicate => return Progress::Idle,
    }
    let submit = Submission {
        active,
        state: &mut slot.engine.lifecycle,
        fd,
        slots,
        target,
        source,
    };
    match W::close_send::<ID>(&mut slot.wire, &mut slot.send) {
        task::Poll::Pending => {
            submit.state.wait_send(true);
            Progress::Idle
        }
        task::Poll::Ready(Ok(())) => {
            submit.state.close.seal();
            submit.buffered::<W, false>(&slot.send, driver)
        }
        task::Poll::Ready(Err(cause)) => {
            end.terminal(terminal::Terminal::Failed(cause));
            submit.state.close.seal();
            submit.buffered::<W, true>(&slot.send, driver)
        }
    }
}

pub(in crate::network) fn flush<'w, 'd: 'w, ID, W>(
    slot: &mut types::Control<'w, 'd, ID, W>,
    slots: &flight::raw::Slots<'d, ID>,
    driver: &mut driver::Local<'d>,
    target: route::Target<'d, ID>,
    source: Source,
) -> Progress
where
    ID: Identity + 'w,
    W: wire::Spec + 'w,
{
    if slot.engine.lifecycle.close.is_discarded() {
        return Progress::Idle;
    }
    let Some(fd) = slot.engine.establish.fd() else {
        return Progress::Idle;
    };
    let handle = slot.engine.establish.ready_handle();
    let end = slot.terminal.send(&mut slot.engine.recv, handle);
    let Some(active) = slot.engine.active.vacant() else {
        return Progress::Idle;
    };
    let submit = Submission {
        active,
        state: &mut slot.engine.lifecycle,
        fd,
        slots,
        target,
        source,
    };
    match end {
        terminal::Admission::Open(end) => match W::flush_send::<ID>(&mut slot.wire, &mut slot.send)
        {
            task::Poll::Pending => {
                submit.state.wait_send(true);
                Progress::Idle
            }
            task::Poll::Ready(Ok(())) => submit.buffered::<W, false>(&slot.send, driver),
            task::Poll::Ready(Err(cause)) => {
                end.terminal(terminal::Terminal::Failed(cause));
                submit.buffered::<W, true>(&slot.send, driver)
            }
        },
        terminal::Admission::Closed => {
            match W::drain_send::<ID>(&mut slot.wire, &mut slot.send, slot.terminal.drain()) {
                task::Poll::Pending => {
                    submit.state.wait_send(true);
                    Progress::Idle
                }
                task::Poll::Ready(()) => submit.buffered::<W, false>(&slot.send, driver),
            }
        }
    }
}
