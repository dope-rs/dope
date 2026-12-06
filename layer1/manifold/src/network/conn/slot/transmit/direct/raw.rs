use crate::network::conn::{
    Source, Submission,
    slot::{transmit::outcome, types},
};
use crate::network::wire::{
    self,
    send::{self, reclaim::Proof},
    terminal,
};
use dope_core::driver::{self, retained::flight, route::Identity};

/// # Safety
/// The input and native message remain fixed through terminal completion or quiescence.
pub(in crate::network) unsafe fn submit<
    'send,
    'w: 'send,
    'd: 'w,
    ID: Identity + 'w,
    W: wire::Spec + 'w,
    I: send::Source<'send>,
>(
    slot: &'send mut types::Control<'w, 'd, ID, W>,
    plain: I,
    slots: &flight::raw::Slots<'d, ID>,
    driver: &mut driver::Local<'d>,
) -> outcome::Handoff<<W::SendStorage<'w> as Proof>::Credit> {
    if slot.engine.lifecycle.close.is_discarded() {
        return outcome::Handoff::blocked();
    }
    let handle = slot.engine.establish.ready_handle();
    let end = match slot.terminal.send(&mut slot.engine.recv, handle) {
        terminal::Admission::Open(end) => end,
        terminal::Admission::Closed => return outcome::Handoff::blocked(),
    };
    let Some(fd) = slot.engine.establish.fd() else {
        return outcome::Handoff::blocked();
    };
    let Some(active) = slot.engine.active.vacant() else {
        return outcome::Handoff::blocked();
    };
    Submission {
        active,
        state: &mut slot.engine.lifecycle,
        fd,
        slots,
        target: slot.key.target(),
        source: Source::Direct,
    }
    .input::<W, I>(&mut slot.wire, &mut slot.send, end, plain, driver)
}
