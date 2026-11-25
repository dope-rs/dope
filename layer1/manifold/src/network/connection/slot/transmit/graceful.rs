use dope_core::{
    driver::{self, retained::flight, route, route::Identity},
    io::fd::handles,
};

use crate::network::connection::duplex::sending;
use crate::network::connection::slot::transmit::outcome;
use crate::network::connection::slot::types;
use crate::network::wire;
use crate::network::wire::{send, terminal};
pub(in crate::network::connection) fn submit_pending<'a, 'w, 'd, ID: Identity + 'w, W: wire::Spec + 'w>(
    context: send::Context<'a, 'w, ID, W, send::Storage<'a, W::SendStorage<'w>>>,
    submit: sending::Submission<'_, 'd, <W::Send as send::Policy<W>>::Reclaim>,
    fd: &handles::Descriptor<'d>,
    slots: &flight::Slots<'d, ID>,
    driver: &mut driver::Context<'_, 'd>,
    target: route::Target<'d, ID>,
    end: terminal::Admission<terminal::Send<'_, terminal::Error<'w, W>>>,
) -> (terminal::Captured, outcome::Progress)
where
    'd: 'w,
{
    let terminal::Admission::Open(end) = end else {
        return (terminal::Captured::None, outcome::Progress::Idle);
    };
    let sending::Pending::Ready(seal) = submit.pending() else {
        return (terminal::Captured::None, outcome::Progress::Idle);
    };
    let done = <W::Send as send::Policy<W>>::close::<ID>(context, end);
    let (ready, captured) = done.into_parts();
    let ready = ready.resolve(captured);
    let submit = seal.seal(ready.is_waiting());
    let submit = submit.submit(fd, slots, driver, target, ready);
    (captured, submit.progress)
}

pub(in crate::network) fn flush<'w, 'd, ID: Identity + 'w, W>(
    slot: &mut types::Control<'w, 'd, ID, W>,
    slots: &flight::Slots<'d, ID>,
    driver: &mut driver::Context<'_, 'd>,
    target: route::Target<'d, ID>,
    source: sending::Source,
) -> outcome::Progress
where
    'd: 'w,
    W: wire::Spec + 'w,
{
    if slot.engine.operations.lifecycle.close.is_discarded() {
        return outcome::Progress::Idle;
    }
    let end = slot.engine.send(&mut slot.terminal);
    let Some(fd) = slot.engine.establish.fd() else {
        return outcome::Progress::Idle;
    };
    let Some(op) = slot.engine.operations.submission(source).try_ready() else {
        return outcome::Progress::Idle;
    };
    let context = send::Context::new(&mut slot.wire, send::Storage::new(&mut slot.send));
    let (attempt, captured) = match end {
        terminal::Admission::Open(end) => {
            let done = <W::Send as send::Policy<W>>::flush::<ID>(context, end);
            let (ready, captured) = done.into_parts();
            let ready = ready.resolve(captured);
            let attempt = op.submit(fd, slots, driver, target, ready);
            (attempt, captured)
        }
        terminal::Admission::Closed => {
            let end = slot.terminal.drain();
            let ready = <W::Send as send::Policy<W>>::drain::<ID>(context, end).close_after();
            let captured = terminal::Captured::None;
            let attempt = op.submit(fd, slots, driver, target, ready);
            (attempt, captured)
        }
    };
    slot.engine.operations.captured(&slot.engine.establish, captured);
    attempt.progress
}
