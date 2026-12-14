use crate::network::{
    conn::{
        Cause,
        event::{Buffered, Completion, ControlRecv, Disposition, ParkRecv},
        pool::{
            self, pending,
            recv::{input, storage::queue::Ops as _},
        },
        setup::Native,
        slot::{recv::Capture, types::Access as _},
    },
    wire::{self, receive::Policy},
};
use dope_core::{
    Errno,
    dope_sys::io::reactor::event::Report,
    driver::{life::Lifecycle, receive::Registration, route::Identity},
    io::event::Control,
};
use std::{ops::ControlFlow, task::Poll};

type Input<'c, 'a, 'w, 'd, ID, W, M, C, N> = (
    &'c mut crate::Control<'w, 'd, ID, W, N>,
    &'c mut pool::Receive<'a, 'd, ID, W, M, C>,
    &'c pending::Queue<'d, ID>,
);

pub(crate) fn control<'a, 'w, 'd: 'w, const FRESH: bool, ID, W, M, C: 'a>(
    (source, recv, pending): Input<'_, 'a, 'w, 'd, ID, W, M, C, impl Native<'d>>,
    Buffered(token, flow, value): Buffered<'d>,
    driver: &mut Lifecycle<'d, impl Report<Event = crate::Reported>>,
) -> Option<Disposition>
where
    ID: Identity + 'w,
    W: wire::Spec + 'w + 'd,
    M: input::Mode<W>,
{
    let (native, (_, fields)) = source;
    let engine = &mut fields.engine;
    let close = engine.is_closing();
    let stop = close || fields.terminal.is_read_done();
    let arm = if FRESH {
        let Some(seen) = engine.recv.observe(token, flow, stop) else {
            driver.received(token, flow, value.result());
            return Some(Disposition::Drop);
        };
        if !seen.probe {
            seen.rearm.is_needed()
        } else if matches!(value, Control::Exhausted(_)) {
            !stop
        } else {
            if let Err(stale) = engine.settle_probe(native) {
                driver.received(token, flow, value.result());
                return Some(Disposition::Stale(stale));
            }
            engine.recv.is_armable(stop)
        }
    } else {
        engine.recv.is_armable(stop)
    };
    let end = !engine.recv.is_armed();
    if close && end {
        pending.bound(recv.rearm.key()).wake();
    }
    if stop && !matches!(value, Control::Failed(_)) {
        if !matches!(value, Control::Eof | Control::Cancelled) {
            driver.received(token, flow, value.result());
        }
        return None;
    }
    if FRESH {
        let eof = fields.terminal.has_eof();
        let paused = eof || (!stop && engine.recv.is_paused());
        if let ControlFlow::Break(slot) = recv.storage.park::<true>(paused, !close || eof) {
            let parked = match slot {
                Ok(vacant) => {
                    vacant.append(Completion::Control(Buffered(token, flow, value)));
                    recv.rearm.queue_if(engine.recv.has_cancel());
                    ParkRecv::Deferred
                }
                Err(cause) => {
                    driver.received(token, flow, value.result());
                    ParkRecv::Failed(cause)
                }
            };
            return Some(Disposition::Parked(parked));
        }
    }
    let next = match value {
        Control::Eof => {
            <<W::Receive as Policy<W>>::Eof as Capture<W>>::capture(source);
            ControlRecv::Eof
        }
        Control::Cancelled => {
            recv.rearm.queue_if(arm);
            ControlRecv::NoChunk
        }
        Control::Failed(cause) => {
            source.discard(Cause::transport(cause));
            ControlRecv::Failed(cause)
        }
        Control::Starved(_) => {
            recv.rearm.queue_if(arm);
            driver.received(token, flow, value.result());
            ControlRecv::NoChunk
        }
        Control::Exhausted(proof) => {
            if engine.recv.arm.has_waiter() || (!FRESH && !end) {
                recv.rearm.queue_if(arm);
                return None;
            }
            if arm && let Ok(entry) = Registration::try_acquire(native.receiver()) {
                match entry.exhausted(proof) {
                    Ok(Poll::Ready(trial)) => {
                        if engine.recv.arm.probe().is_needed() {
                            trial.commit();
                            recv.rearm.queue();
                        }
                    }
                    Ok(Poll::Pending) => engine.recv.arm.wait(),
                    Err((_, stale)) => {
                        driver.received(token, flow, Err(Errno::NO_BUFFER_SPACE));
                        return Some(Disposition::Stale(stale));
                    }
                }
            } else {
                driver.received(token, flow, Err(Errno::NO_BUFFER_SPACE));
                return None;
            }
            ControlRecv::NoChunk
        }
    };
    Some(Disposition::Control(next))
}
