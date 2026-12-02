use crate::network::connection::{
    duplex::{sending, state},
    slot::types,
};
use crate::network::wire::{self, send, terminal};
use dope_core::driver::{
    self,
    retained::flight,
    route::{self, Identity},
};
use send::{Store as _, reclaim::Policy as _};

pub(in crate::network::connection) fn submit_pending<'w, 'd: 'w, ID, W>(
    slot: &mut types::Control<'w, 'd, ID, W>,
    slots: &flight::Slots<'d, ID>,
    driver: &mut driver::Local<'d>,
    target: route::Target<'d, ID>,
    source: sending::Source,
) -> send::Progress
where
    ID: Identity + 'w,
    W: wire::Spec + 'w,
{
    if slot.engine.operations.lifecycle.close.is_discarded() {
        return send::Progress::Idle;
    }
    let handle = slot.engine.establish.ready_handle();
    let end = match slot.terminal.send(&mut slot.engine.operations.recv, handle) {
        terminal::Admission::Open(end) => end,
        terminal::Admission::Closed => return send::Progress::Idle,
    };
    let Some(fd) = slot.engine.establish.fd() else {
        return send::Progress::Idle;
    };
    let Some(active) = slot.engine.operations.sending.active.vacant() else {
        return send::Progress::Idle;
    };
    match slot.engine.operations.lifecycle.close.check_seal() {
        state::Seal::Ready => {}
        state::Seal::Missing | state::Seal::Duplicate => return send::Progress::Idle,
    }
    match W::close_send::<ID>(&mut slot.wire, &mut slot.send) {
        std::task::Poll::Pending => {
            slot.engine.operations.lifecycle.wait_send(true);
            send::Progress::Idle
        }
        std::task::Poll::Ready(Ok(())) => {
            slot.engine.operations.lifecycle.close.seal();
            if W::Reclaim::RETAINS_DIRECT_INPUT {
                sending::idle::<false>(&mut slot.engine.operations.lifecycle)
            } else {
                sending::publish::<_, _, false>(
                    active,
                    &mut slot.engine.operations.lifecycle,
                    source,
                    fd,
                    slots,
                    driver,
                    target,
                    send::Plain::proven(slot.send.as_slice()),
                )
            }
        }
        std::task::Poll::Ready(Err(cause)) => {
            end.terminal(terminal::Terminal::Failed(cause));
            slot.engine.operations.lifecycle.close.seal();
            if W::Reclaim::RETAINS_DIRECT_INPUT {
                sending::idle::<true>(&mut slot.engine.operations.lifecycle)
            } else {
                sending::publish::<_, _, true>(
                    active,
                    &mut slot.engine.operations.lifecycle,
                    source,
                    fd,
                    slots,
                    driver,
                    target,
                    send::Plain::proven(slot.send.as_slice()),
                )
            }
        }
    }
}

pub(in crate::network) fn flush<'w, 'd: 'w, ID, W>(
    slot: &mut types::Control<'w, 'd, ID, W>,
    slots: &flight::Slots<'d, ID>,
    driver: &mut driver::Local<'d>,
    target: route::Target<'d, ID>,
    source: sending::Source,
) -> send::Progress
where
    ID: Identity + 'w,
    W: wire::Spec + 'w,
{
    if slot.engine.operations.lifecycle.close.is_discarded() {
        return send::Progress::Idle;
    }
    let Some(fd) = slot.engine.establish.fd() else {
        return send::Progress::Idle;
    };
    let handle = slot.engine.establish.ready_handle();
    let end = slot.terminal.send(&mut slot.engine.operations.recv, handle);
    let Some(active) = slot.engine.operations.sending.active.vacant() else {
        return send::Progress::Idle;
    };
    match end {
        terminal::Admission::Open(end) => match W::flush_send::<ID>(&mut slot.wire, &mut slot.send)
        {
            std::task::Poll::Pending => {
                slot.engine.operations.lifecycle.wait_send(true);
                send::Progress::Idle
            }
            std::task::Poll::Ready(Ok(())) if W::Reclaim::RETAINS_DIRECT_INPUT => {
                sending::idle::<false>(&mut slot.engine.operations.lifecycle)
            }
            std::task::Poll::Ready(Ok(())) => sending::publish::<_, _, false>(
                active,
                &mut slot.engine.operations.lifecycle,
                source,
                fd,
                slots,
                driver,
                target,
                send::Plain::proven(slot.send.as_slice()),
            ),
            std::task::Poll::Ready(Err(cause)) => {
                end.terminal(terminal::Terminal::Failed(cause));
                if W::Reclaim::RETAINS_DIRECT_INPUT {
                    sending::idle::<true>(&mut slot.engine.operations.lifecycle)
                } else {
                    sending::publish::<_, _, true>(
                        active,
                        &mut slot.engine.operations.lifecycle,
                        source,
                        fd,
                        slots,
                        driver,
                        target,
                        send::Plain::proven(slot.send.as_slice()),
                    )
                }
            }
        },
        terminal::Admission::Closed => {
            match W::drain_send::<ID>(&mut slot.wire, &mut slot.send, slot.terminal.drain()) {
                std::task::Poll::Pending => {
                    slot.engine.operations.lifecycle.wait_send(true);
                    send::Progress::Idle
                }
                std::task::Poll::Ready(()) if W::Reclaim::RETAINS_DIRECT_INPUT => {
                    sending::idle::<true>(&mut slot.engine.operations.lifecycle)
                }
                std::task::Poll::Ready(()) => sending::publish::<_, _, true>(
                    active,
                    &mut slot.engine.operations.lifecycle,
                    source,
                    fd,
                    slots,
                    driver,
                    target,
                    send::Plain::proven(slot.send.as_slice()),
                ),
            }
        }
    }
}
