use crate::network::conn::{
    Source, send_input,
    setup::Native,
    slot::{transmit::outcome, types},
};
use crate::network::wire::{
    self,
    send::{self, reclaim::Proof},
    terminal,
};
use dope_core::{
    Errno,
    driver::{self, retained::flight, route::Identity},
    io::socket,
};

/// # Safety
/// The input and native message remain fixed through terminal completion or quiescence.
/// `ADMITTED` requires the original exclusive writer's open, vacant reservation.
pub(in crate::network) unsafe fn submit<
    'send,
    'w: 'send,
    'd: 'w,
    ID: Identity + 'w,
    W: wire::Spec + 'w,
    I: send::Source<'send>,
    const ADMITTED: bool,
    N: Native<'d>,
>(
    slot: &'send mut types::Control<'w, 'd, ID, W, N>,
    plain: I,
    slots: &flight::raw::Slots<'d, ID>,
    driver: &mut driver::Local<'d>,
) -> Result<outcome::Handoff<<W::SendStorage<'w> as Proof>::Credit>, Errno> {
    use outcome::{Handoff, Progress};
    use socket::raw::Endpoint as _;
    if !ADMITTED && slot.engine.lifecycle.close.is_discarded() {
        return Ok(Handoff::empty(Progress::Idle));
    }
    let Some(fd) = slot.engine.establish.fd() else {
        return Ok(Handoff::empty(Progress::Idle));
    };
    let end = match slot.terminal.send(&mut slot.engine.recv, fd.receiver()) {
        terminal::Admission::Open(end) => end,
        terminal::Admission::Closed => return Ok(Handoff::empty(Progress::Idle)),
    };
    let active = if ADMITTED {
        // SAFETY: the direct reservation established vacancy and owns this slot until submission.
        unsafe { slot.engine.active.vacancy() }
    } else {
        let Some(active) = slot.engine.active.vacant() else {
            return Ok(Handoff::empty(Progress::Idle));
        };
        active
    };
    let target = slot.key.target();
    Ok(send_input::<ID, W, I, _>(
        (active, &mut slot.engine.lifecycle),
        (fd, slots, target),
        Source::Direct,
        (&mut slot.wire, &mut slot.send),
        end,
        plain,
        driver,
    ))
}
