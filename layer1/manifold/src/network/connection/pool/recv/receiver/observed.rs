use std::{ops::ControlFlow, task::Poll};

use dope_core::{
    driver::{self, receive::{Absent, Registration}, route::Identity},
    io::event::net::recv::Control,
};

use crate::network::{
    connection::{
        event,
        pool::{pending, recv::{Borrow, arrival, delivery, input, storage::queue::Ops as _}},
        slot::{self, types},
    },
    wire::{self, receive},
};

pub(crate) fn dispatch<'w, 'd: 'w, ID: Identity + 'w, W, M>(
    control: &mut types::Control<'w, 'd, ID, W>,
    recv: &mut Borrow<'_, 'd, ID, M::Ingress, input::Receipt<W, M>>,
    pending: pending::Handle<'_, 'd, ID>,
    item: Control<'d>,
    phase: arrival::Timing,
    driver: &mut driver::Context<'_, 'd>,
) -> Result<Option<event::ControlRecv>, event::Disposition>
where
    W: wire::Spec + 'w + 'd,
    M: input::Mode<W>,
    <W::Receive as receive::Policy<W>>::Eof: slot::recv::Capture<W>,
{
    let close = control.is_closing();
    let stop = control.is_recv_done();
    let (mut arm, probe, fresh) = match phase {
        arrival::Timing::Fresh(more) => {
            let Some(seen) = control.engine.operations.observe_recv(item.token(), more, stop) else {
                driver.reclaim(item.rejoin());
                return Ok(None);
            };
            (seen.rearm().is_needed(), seen.is_probe(), true)
        }
        arrival::Timing::Replay(()) => (
            control.engine.operations.recv.is_armable(stop), false, false,
        ),
    };
    let end = !control.engine.operations.recv.is_armed();
    if probe && !matches!(item, Control::Exhausted(_)) {
        if let Err(stale) = control.engine.settle_probe() {
            driver.reclaim(item.rejoin());
            return Err(event::Disposition::Stale(stale));
        }
        arm = control.engine.operations.recv.is_armable(stop);
    } else if probe {
        arm = !stop;
    }
    if close && end {
        pending.wake();
    }
    if stop && !matches!(item, Control::Failed(_)) {
        match item {
            Control::Eof(_) | Control::Cancelled(_) => {}
            other => driver.reclaim(other.rejoin()),
        }
        return Ok(None);
    }
    let close = close && !control.terminal.has_eof();
    let paused = control.terminal.has_eof()
        || (control.engine.operations.recv.is_paused()
            && !close
            && !control.terminal.is_read_done());
    match recv.storage.park::<true>(paused, fresh && !close) {
        ControlFlow::Continue(()) => {}
        ControlFlow::Break(Err(error)) => {
            driver.reclaim(item.rejoin());
            return Err(event::Disposition::Parked(event::ParkRecv::Failed(error)));
        }
        ControlFlow::Break(Ok(vacant)) => {
            vacant.append(event::Kind::Control(arrival::QueuedControl::new(item)));
            if control.engine.operations.recv.has_cancel() {
                recv.rearm.queue();
            }
            return Err(event::Disposition::Parked(event::ParkRecv::Deferred));
        }
    }
    let next = match item {
        Control::Eof(_) => control.recv_eof(),
        Control::Cancelled(_) => control.cancelled(end, arm),
        Control::Exhausted(full) => {
            let engine = &mut control.engine;
            if engine.operations.recv.exhaustion().has_waiter() || (!fresh && !end) {
                if arm {
                    recv.rearm.queue();
                }
                return Ok(None);
            }
            if !arm {
                driver.reclaim(full.rejoin());
                return Ok(None);
            }
            let target = engine.ready_handle().target();
            let registration = match Registration::try_acquire(target) {
                Ok(registration) => registration,
                Err(Absent) => {
                    driver.reclaim(full.rejoin());
                    return Ok(None);
                }
            };
            match full.register(registration) {
                Ok(Poll::Ready(trial)) => {
                    if engine.operations.recv.exhaustion().try_probe().is_started() {
                        trial.commit();
                        recv.rearm.queue();
                    }
                }
                Ok(Poll::Pending) => engine.operations.recv.exhaustion().pending(),
                Err((full, stale)) => {
                    driver.reclaim(full.rejoin());
                    return Err(event::Disposition::Stale(stale));
                }
            }
            slot::Control::NoChunk { needs_rearm: false }
        }
        Control::Starved(error) => {
            let next = delivery::Data::<ID, W, M::Kind>::control(
                recv.rearm.reborrow(), slot::Control::NoChunk { needs_rearm: arm },
            );
            driver.reclaim(Control::Starved(error).rejoin());
            return Ok(Some(next));
        }
        Control::Failed(error) => control.recv_failed(*error.value()),
    };
    Ok(Some(delivery::Data::<ID, W, M::Kind>::control(
        recv.rearm.reborrow(), next,
    )))
}
