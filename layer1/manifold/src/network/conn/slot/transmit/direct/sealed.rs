use crate::network::conn::{Source, send_input, setup::Native, slot::transmit::outcome};
use crate::network::listener::writer::memory::Submission;
use crate::network::wire::{
    self,
    send::{self, reclaim::Proof},
    terminal,
};
use dope_core::{
    driver::{self, route::Identity},
    io::socket,
};

pub(in crate::network) fn submit<
    'send,
    'w: 'send,
    'd: 'w,
    ID: Identity + 'w,
    W: wire::Spec + 'w,
    I: send::Source<'send>,
    const ADMITTED: bool,
    N: Native<'d>,
>(
    offer: Submission<'send, 'w, 'd, ID, W, I, N, ADMITTED>,
    driver: &mut driver::Local<'d>,
) -> outcome::Handoff<<W::SendStorage<'w> as Proof>::Credit> {
    use outcome::{Handoff, Progress};
    use socket::raw::Endpoint as _;
    let ((native, (send, fields)), plain, slots) = offer.into_parts();
    if !ADMITTED && fields.engine.lifecycle.close.is_discarded() {
        return Handoff::empty(Progress::Idle);
    }
    let Some(fd) = native.fd() else {
        return Handoff::empty(Progress::Idle);
    };
    let end = match fields.terminal.send(&mut fields.engine.recv, fd.receiver()) {
        terminal::Admission::Open(end) => end,
        terminal::Admission::Closed => return Handoff::empty(Progress::Idle),
    };
    let active = if ADMITTED {
        // SAFETY: the direct reservation established vacancy and owns this slot until submission.
        unsafe { fields.engine.active.vacancy() }
    } else {
        let Some(active) = fields.engine.active.vacant() else {
            return Handoff::empty(Progress::Idle);
        };
        active
    };
    let target = fields.key.target();
    send_input::<ID, W, I, _>(
        (active, &mut fields.engine.lifecycle),
        (fd, slots, target),
        Source::Direct,
        (&mut fields.wire, send),
        end,
        plain,
        driver.into(),
    )
}
