use crate::network::conn::slot::transmit::outcome::Progress;
use crate::network::conn::{Active, Source, slot::types, state};
use crate::network::wire::{self, send, terminal};
use dope_core::driver::{
    self,
    retained::flight,
    route::{self, Identity},
};
use dope_core::io::transfer;
use send::{Store as _, reclaim::Policy as _};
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
    match W::close_send::<ID>(&mut slot.wire, &mut slot.send) {
        task::Poll::Pending => {
            slot.engine.lifecycle.wait_send(true);
            Progress::Idle
        }
        task::Poll::Ready(Ok(())) => {
            slot.engine.lifecycle.close.seal();
            if W::Reclaim::RETAINS_DIRECT_INPUT {
                slot.engine.lifecycle.idle::<false>()
            } else {
                Active::publish::<_, _, false>(
                    active,
                    &mut slot.engine.lifecycle,
                    source,
                    fd,
                    slots,
                    driver,
                    target,
                    transfer::View::prefix(slot.send.as_slice()),
                )
            }
        }
        task::Poll::Ready(Err(cause)) => {
            end.terminal(terminal::Terminal::Failed(cause));
            slot.engine.lifecycle.close.seal();
            if W::Reclaim::RETAINS_DIRECT_INPUT {
                slot.engine.lifecycle.idle::<true>()
            } else {
                Active::publish::<_, _, true>(
                    active,
                    &mut slot.engine.lifecycle,
                    source,
                    fd,
                    slots,
                    driver,
                    target,
                    transfer::View::prefix(slot.send.as_slice()),
                )
            }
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
    match end {
        terminal::Admission::Open(end) => match W::flush_send::<ID>(&mut slot.wire, &mut slot.send)
        {
            task::Poll::Pending => {
                slot.engine.lifecycle.wait_send(true);
                Progress::Idle
            }
            task::Poll::Ready(Ok(())) if W::Reclaim::RETAINS_DIRECT_INPUT => {
                slot.engine.lifecycle.idle::<false>()
            }
            task::Poll::Ready(Ok(())) => Active::publish::<_, _, false>(
                active,
                &mut slot.engine.lifecycle,
                source,
                fd,
                slots,
                driver,
                target,
                transfer::View::prefix(slot.send.as_slice()),
            ),
            task::Poll::Ready(Err(cause)) => {
                end.terminal(terminal::Terminal::Failed(cause));
                if W::Reclaim::RETAINS_DIRECT_INPUT {
                    slot.engine.lifecycle.idle::<true>()
                } else {
                    Active::publish::<_, _, true>(
                        active,
                        &mut slot.engine.lifecycle,
                        source,
                        fd,
                        slots,
                        driver,
                        target,
                        transfer::View::prefix(slot.send.as_slice()),
                    )
                }
            }
        },
        terminal::Admission::Closed => {
            match W::drain_send::<ID>(&mut slot.wire, &mut slot.send, slot.terminal.drain()) {
                task::Poll::Pending => {
                    slot.engine.lifecycle.wait_send(true);
                    Progress::Idle
                }
                task::Poll::Ready(()) if W::Reclaim::RETAINS_DIRECT_INPUT => {
                    slot.engine.lifecycle.idle::<true>()
                }
                task::Poll::Ready(()) => Active::publish::<_, _, true>(
                    active,
                    &mut slot.engine.lifecycle,
                    source,
                    fd,
                    slots,
                    driver,
                    target,
                    transfer::View::prefix(slot.send.as_slice()),
                ),
            }
        }
    }
}
