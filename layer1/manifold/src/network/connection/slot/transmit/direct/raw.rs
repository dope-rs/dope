use crate::network::connection::{
    duplex::sending,
    slot::{transmit::outcome, types},
};
use crate::network::wire::{self, send, terminal};
use dope_core::driver::{self, retained::flight, route::Identity};

/// # Safety
/// The input and native message remain fixed through terminal completion or quiescence.
pub unsafe fn submit<
    'send,
    'w: 'send,
    'd: 'w,
    ID: Identity + 'w,
    W: wire::Spec + 'w,
    I: send::Source<'send>,
>(
    slot: &'send mut types::Control<'w, 'd, ID, W>,
    plain: I,
    slots: &flight::Slots<'d, ID>,
    driver: &mut driver::Local<'d>,
) -> outcome::Handoff<W::Reclaim> {
    if slot.engine.operations.lifecycle.close.is_discarded() {
        return outcome::Handoff::blocked();
    }
    let handle = slot.engine.establish.ready_handle();
    let end = match slot.terminal.send(&mut slot.engine.operations.recv, handle) {
        terminal::Admission::Open(end) => end,
        terminal::Admission::Closed => return outcome::Handoff::blocked(),
    };
    let Some(fd) = slot.engine.establish.fd() else {
        return outcome::Handoff::blocked();
    };
    let Some(active) = slot.engine.operations.sending.active.vacant() else {
        return outcome::Handoff::blocked();
    };
    sending::input::<ID, W, I>(
        active,
        &mut slot.engine.operations.lifecycle,
        &mut slot.wire,
        &mut slot.send,
        end,
        fd,
        slots,
        driver,
        slot.key.target(),
        sending::Source::Direct,
        plain,
    )
}
