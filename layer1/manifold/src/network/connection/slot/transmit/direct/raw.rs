use dope_core::driver::{self, retained::flight, route::Identity};

use crate::network::connection::duplex::sending;
use crate::network::connection::slot::transmit::outcome;
use crate::network::connection::slot::types;
use crate::network::wire;
use crate::network::wire::{send, terminal};

/// # Safety
/// The caller retains the exact input backing and any native descriptors at
/// their submitted addresses through terminal completion or quiescence.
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
    driver: &mut driver::Context<'_, 'd>,
) -> outcome::Handoff<<W::Send as send::Policy<W>>::Reclaim> {
    let end = match slot.engine.send(&mut slot.terminal) {
        terminal::Admission::Open(end) => end,
        terminal::Admission::Closed => return outcome::Handoff::blocked(),
    };
    let Some(fd) = slot.engine.establish.fd() else {
        return outcome::Handoff::blocked();
    };
    let Some(submit) = slot
        .engine
        .operations
        .submission(sending::Source::Direct)
        .try_ready()
    else {
        return outcome::Handoff::blocked();
    };
    let context = send::Context::new(&mut slot.wire, send::Storage::new(&mut slot.send));
    let done = <W::Send as send::Policy<W>>::prepare::<ID, I>(context, plain, end);
    let (ready, captured) = done.into_parts();
    let ready = ready.resolve(captured);
    let submit = submit.submit(fd, slots, driver, slot.key.target(), ready);
    slot.engine.operations.captured(&slot.engine.establish, captured);
    submit
}
