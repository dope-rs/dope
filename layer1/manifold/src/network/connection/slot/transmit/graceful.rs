use dope_core::driver::{self, retained::flight, route::{self, Identity}};
use crate::network::connection::{duplex::sending, slot::types};
use crate::network::wire::{self, send, terminal};

pub(in crate::network::connection) fn submit_pending<'w, 'd: 'w, ID, W>(
    slot: &mut types::Control<'w, 'd, ID, W>,
    slots: &flight::Slots<'d, ID>, driver: &mut driver::Local<'d>,
    target: route::Target<'d, ID>, source: sending::Source,
) -> send::Progress
where ID: Identity + 'w, W: wire::Spec + 'w,
{
    if slot.engine.operations.lifecycle.close.is_discarded() { return send::Progress::Idle; }
    let handle = slot.engine.establish.ready_handle();
    let end = match slot.terminal.send(&mut slot.engine.operations.recv, handle) {
        terminal::Admission::Open(end) => end,
        terminal::Admission::Closed => return send::Progress::Idle,
    };
    let Some(fd) = slot.engine.establish.fd() else { return send::Progress::Idle; };
    let Some(active) = slot.engine.operations.sending.active.vacant() else {
        return send::Progress::Idle;
    };
    let ready = send::Ready::new(
        active, &mut slot.engine.operations.lifecycle,
        &mut slot.wire, &mut slot.send, fd, slots, &mut *driver, target, source,
    );
    let Some(seal) = ready.try_seal() else { return send::Progress::Idle; };
    <W::Send as send::Policy<W>>::close(seal, end)
}

pub(in crate::network) fn flush<'w, 'd: 'w, ID, W>(
    slot: &mut types::Control<'w, 'd, ID, W>,
    slots: &flight::Slots<'d, ID>, driver: &mut driver::Local<'d>,
    target: route::Target<'d, ID>, source: sending::Source,
) -> send::Progress
where ID: Identity + 'w, W: wire::Spec + 'w,
{
    if slot.engine.operations.lifecycle.close.is_discarded() { return send::Progress::Idle; }
    let Some(fd) = slot.engine.establish.fd() else { return send::Progress::Idle; };
    let handle = slot.engine.establish.ready_handle();
    let end = slot.terminal.send(&mut slot.engine.operations.recv, handle);
    let Some(active) = slot.engine.operations.sending.active.vacant() else {
        return send::Progress::Idle;
    };
    let ready = send::Ready::new(
        active, &mut slot.engine.operations.lifecycle,
        &mut slot.wire, &mut slot.send, fd, slots, &mut *driver, target, source,
    );
    match end {
        terminal::Admission::Open(end) => <W::Send as send::Policy<W>>::flush(ready, end),
        terminal::Admission::Closed => <W::Send as send::Policy<W>>::drain(ready, slot.terminal.drain()),
    }
}
