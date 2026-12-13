use crate::network::conn::Cause;
use crate::network::conn::setup::Native;
use dope_core::driver::receive::Target as _;
use dope_core::driver::{
    self,
    result::{self, SubmitCause},
    retained::flight,
    route::Identity,
};
use send::Store as _;

use crate::network::{
    conn::{Source, egress, event, pool::pending, slot::types::Access as _, state},
    wire::{self, send, send::reclaim, terminal},
};

pub mod direct;
mod finalize;
pub(crate) mod graceful;
mod invalid;
pub mod outcome;

pub use finalize::Finalize;
pub use invalid::Invalid;

/// Immediate outcome of one egress submission attempt.
#[must_use]
pub(crate) enum Attempt {
    Runnable,
    Waiting,
    Quiescent,
    Reclaimed(egress::Pending),
    Invalid(Invalid),
    Rejected(event::SendFailure<result::SubmitError>, reclaim::Advance),
}

pub(crate) fn finish_end<'w, 'd: 'w, ID: Identity + 'w, W: wire::Spec + 'w>(
    (native, (_, fields)): &mut crate::Control<'w, 'd, ID, W, impl Native<'d>>,
) {
    let kind = fields.terminal.kind();
    match fields.terminal.finish_send() {
        terminal::Wake::Idle => {}
        terminal::Wake::Ready => native.receiver().activate(),
    }
    if fields.terminal.is_done() {
        match kind {
            Some(terminal::Kind::Clean) => {
                fields.engine.lifecycle.close.seal();
                fields.engine.lifecycle.drain(Cause::PeerEof);
            }
            Some(terminal::Kind::Failed) | None => {
                fields.engine.lifecycle.close(Cause::Wire);
            }
        }
    }
}

pub(crate) fn commit<'w, 'd: 'w, ID: Identity + 'w, W: wire::Spec + 'w>(
    slot: &mut crate::Control<'w, 'd, ID, W, impl Native<'d>>,
    slots: &flight::raw::Slots<'d, ID>,
    handle: pending::Handle<'_, 'd, ID>,
    driver: &mut driver::Local<'d>,
) -> Finalize<()> {
    let done = finish(slot, slots, driver);
    handle.wait_send::<W>(slot.send_status().is_waiting());
    done
}

fn finish<'w, 'd: 'w, ID: Identity + 'w, W: wire::Spec + 'w>(
    slot: &mut crate::Control<'w, 'd, ID, W, impl Native<'d>>,
    slots: &flight::raw::Slots<'d, ID>,
    driver: &mut driver::Local<'d>,
) -> Finalize<()> {
    let (_, (_, fields)) = slot;
    if !fields.terminal.has_send() {
        return Finalize::Settled;
    }
    if fields.engine.lifecycle.close.is_discarded() {
        finish_end(slot);
        return Finalize::Abandoned;
    }
    if fields.engine.active.get().is_some() {
        return Finalize::Armed(());
    }
    match fields.engine.lifecycle.close.request() {
        state::Request::Ready => {}
        state::Request::Discarded => {
            finish_end(slot);
            return Finalize::Abandoned;
        }
        state::Request::Duplicate => {}
    }
    let target = fields.key.target();
    match graceful::flush::<false, _, _>(slot, slots, driver, target, Source::Terminal) {
        outcome::Progress::Submitted => Finalize::Armed(()),
        outcome::Progress::Idle | outcome::Progress::Ended
            if slot.fields().engine.lifecycle.is_waiting::<W>() =>
        {
            Finalize::Armed(())
        }
        outcome::Progress::Rejected(error) => {
            slot.discard(Cause::Capacity);
            Finalize::Rejected(event::SendFailure::Terminal(error))
        }
        outcome::Progress::Discarded => {
            finish_end(slot);
            Finalize::Abandoned
        }
        outcome::Progress::Idle | outcome::Progress::Ended => {
            if !slot.1.0.view().len().is_zero() {
                slot.discard(Cause::Transport);
                Finalize::Abandoned
            } else {
                finish_end(slot);
                Finalize::Settled
            }
        }
    }
}

pub(crate) fn seal<'w, 'd: 'w, ID: Identity + 'w, W: wire::Spec + 'w>(
    slot: &mut crate::Control<'w, 'd, ID, W, impl Native<'d>>,
    slots: &flight::raw::Slots<'d, ID>,
    driver: &mut driver::Local<'d>,
) -> Finalize<()> {
    let (native, (_, fields)) = slot;
    if native.fd().is_none() {
        return Finalize::Settled;
    }
    match fields.engine.lifecycle.close.request() {
        state::Request::Ready | state::Request::Duplicate => {}
        state::Request::Discarded => return Finalize::Abandoned,
    }
    let target = fields.key.target();
    let progress = if fields.engine.lifecycle.close.can_seal() {
        graceful::flush::<true, _, _>(slot, slots, driver, target, Source::Terminal)
    } else {
        graceful::flush::<false, _, _>(slot, slots, driver, target, Source::Terminal)
    };
    if let outcome::Progress::Rejected(error) = progress {
        if error.cause() != SubmitCause::Full {
            slot.discard(Cause::Capacity);
        }
        return Finalize::Rejected(event::SendFailure::Terminal(error));
    }
    let engine = &slot.fields().engine;
    if engine.active.get().is_some() || engine.lifecycle.is_waiting::<W>() {
        engine.lifecycle.close(Cause::Handler);
        return Finalize::Armed(());
    }
    Finalize::Settled
}
