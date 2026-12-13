use crate::network::conn::Cause;
use crate::network::conn::setup::Native;
use dope_core::dope_sys::io::reactor::{
    complete::flags::Flow,
    event::{Report, kind},
};
use std::{ops::ControlFlow, task::Poll};

use dope_core::{
    Errno,
    driver::{
        life::Lifecycle,
        receive::{Absent, Exhausted, Registration},
        route::{self, Identity},
    },
    io::{
        event::{Retryable, Stop},
        transfer::Len,
    },
};

use crate::network::{
    conn::{
        event::{Buffered, Completion, ControlRecv, Deferred, Disposition, ParkRecv},
        pool::{
            self, pending,
            recv::{Rearm, input, storage::queue},
        },
        slot::{recv::Capture, types::Access as _},
    },
    wire::{self, receive::Policy},
};
use queue::Ops as _;

type Target<'d> = route::Erased<'d, kind::Recv>;
type Input<'c, 'a, 'w, 'd, ID, W, M, C, N> = (
    &'c mut crate::Control<'w, 'd, ID, W, N>,
    &'c mut pool::Receive<'a, 'd, ID, W, M, C>,
    &'c pending::Queue<'d, ID>,
);

pub(crate) fn control<'a, 'w, 'd: 'w, const FRESH: bool, ID, W, M, C: 'a, T>(
    (source, recv, pending): Input<'_, 'a, 'w, 'd, ID, W, M, C, impl Native<'d>>,
    (token, flow, value): (Target<'d>, Flow, T),
    driver: &mut Lifecycle<'d, impl Report<Event = crate::Reported>>,
) -> Option<Disposition>
where
    ID: Identity + 'w,
    W: wire::Spec + 'w + 'd,
    M: input::Mode<W>,
    T: Control<'d>,
{
    let (arm, end, paused, follows) =
        match observe::<FRESH, ID, W, T>(source, pending.bound(recv.rearm.key()), token, flow) {
            Ok(Some(state)) => state,
            Ok(None) => {
                if T::REPORT_STOP {
                    driver.received(token, flow, value.result());
                }
                return None;
            }
            Err(cause) => {
                driver.received(token, flow, value.result());
                return Some(cause);
            }
        };
    if FRESH && let ControlFlow::Break(slot) = recv.storage.park::<true>(paused, follows) {
        match slot {
            Ok(vacant) => {
                vacant.append(Completion::Control(value.buffered(token, flow)));
                if source.fields().engine.recv.has_cancel() {
                    recv.rearm.queue();
                }
                return Some(Disposition::Parked(ParkRecv::Deferred));
            }
            Err(cause) => {
                driver.received(token, flow, value.result());
                return Some(Disposition::Parked(ParkRecv::Failed(cause)));
            }
        }
    }
    match value.apply::<FRESH, ID, W>(token, flow, source, &mut recv.rearm, (arm, end), driver) {
        Ok(Some(next)) => Some(Disposition::Control(next)),
        Ok(None) => None,
        Err(cause) => Some(cause),
    }
}

pub(crate) fn replay<'a, 'w, 'd: 'w, ID, W, M, R: 'a>(
    source: &mut crate::Control<'w, 'd, ID, W, impl Native<'d>>,
    recv: &mut pool::Receive<'a, 'd, ID, W, M, R>,
    pending: &pending::Queue<'d, ID>,
    Buffered(token, flow, value): Buffered<'d>,
    driver: &mut Lifecycle<'d, impl Report<Event = crate::Reported>>,
) -> Option<Disposition>
where
    ID: Identity + 'w,
    W: wire::Spec + 'd,
    M: input::Mode<W>,
{
    let state = (source, recv, pending);
    match value {
        Deferred::Eof => {
            control::<false, ID, W, M, R, _>(state, (token, flow, Stop::<true>), driver)
        }
        Deferred::Cancelled => {
            control::<false, ID, W, M, R, _>(state, (token, flow, Stop::<false>), driver)
        }
        Deferred::Failed(v) => control::<false, ID, W, M, R, _>(state, (token, flow, v), driver),
        Deferred::Starved(v) => control::<false, ID, W, M, R, _>(state, (token, flow, v), driver),
        Deferred::Exhausted(v) => control::<false, ID, W, M, R, _>(state, (token, flow, v), driver),
    }
}

fn observe<
    'w,
    'd: 'w,
    const FRESH: bool,
    ID: Identity + 'w,
    W: wire::Spec + 'w + 'd,
    T: Control<'d>,
>(
    (native, (_, control)): &mut crate::Control<'w, 'd, ID, W, impl Native<'d>>,
    pending: pending::Handle<'_, 'd, ID>,
    token: Target<'d>,
    flow: Flow,
) -> Result<Option<(bool, bool, bool, bool)>, Disposition> {
    let close = control.engine.is_closing();
    let stop = control.is_recv_done();
    let (mut arm, probe) = if FRESH {
        let Some(seen) = control.engine.recv.observe(token, flow, stop) else {
            return Err(Disposition::Drop);
        };
        (seen.rearm.is_needed(), seen.probe)
    } else {
        (control.engine.recv.is_armable(stop), false)
    };
    let end = !control.engine.recv.is_armed();
    if probe && !T::EXHAUSTED {
        control
            .engine
            .settle_probe(native)
            .map_err(Disposition::Stale)?;
        arm = control.engine.recv.is_armable(stop);
    } else if probe {
        arm = !stop;
    }
    if close && end {
        pending.wake();
    }
    if stop && !T::FAILED {
        return Ok(None);
    }
    let eof = FRESH && control.terminal.has_eof();
    let paused = FRESH
        && (eof || (!close && control.engine.recv.is_paused() && !control.terminal.is_read_done()));
    Ok(Some((arm, end, paused, FRESH && (!close || eof))))
}

pub(crate) trait Control<'d>: Sized {
    const EXHAUSTED: bool = false;
    const FAILED: bool = false;
    const REPORT_STOP: bool = true;

    fn result(&self) -> Result<Len, Errno>;

    fn buffered(self, token: Target<'d>, flow: Flow) -> Buffered<'d>;

    fn apply<'w, const FRESH: bool, ID: Identity + 'w, W: wire::Spec + 'w + 'd>(
        self,
        token: Target<'d>,
        flow: Flow,
        control: &mut crate::Control<'w, 'd, ID, W, impl Native<'d>>,
        rearm: &mut Rearm<'_, 'd, ID>,
        state: (bool, bool),
        driver: &mut Lifecycle<'d, impl Report<Event = crate::Reported>>,
    ) -> Result<Option<ControlRecv>, Disposition>
    where
        'd: 'w;
}

impl<'d, const EOF: bool> Control<'d> for Stop<EOF> {
    const REPORT_STOP: bool = false;

    fn result(&self) -> Result<Len, Errno> {
        Self::RESULT
    }

    fn buffered(self, token: Target<'d>, flow: Flow) -> Buffered<'d> {
        let done = if EOF {
            Deferred::Eof
        } else {
            Deferred::Cancelled
        };
        Buffered(token, flow, done)
    }

    fn apply<'w, const FRESH: bool, ID: Identity + 'w, W: wire::Spec + 'w + 'd>(
        self,
        _: Target<'d>,
        _: Flow,
        control: &mut crate::Control<'w, 'd, ID, W, impl Native<'d>>,
        rearm: &mut Rearm<'_, 'd, ID>,
        (arm, end): (bool, bool),
        _driver: &mut Lifecycle<'d, impl Report<Event = crate::Reported>>,
    ) -> Result<Option<ControlRecv>, Disposition>
    where
        'd: 'w,
    {
        if EOF {
            if !control.fields().terminal.is_read_done() {
                <<W::Receive as Policy<W>>::Eof as Capture<W>>::capture(control);
                return Ok(Some(ControlRecv::Eof));
            }
        } else if end && control.fields().engine.is_closing() {
            return Ok(Some(ControlRecv::Cancelled));
        } else if arm {
            rearm.queue();
        }
        Ok(Some(ControlRecv::NoChunk))
    }
}

impl<'d> Control<'d> for Errno {
    const FAILED: bool = true;

    fn result(&self) -> Result<Len, Errno> {
        Err(*self)
    }

    fn buffered(self, token: Target<'d>, flow: Flow) -> Buffered<'d> {
        Buffered(token, flow, Deferred::Failed(self))
    }

    fn apply<'w, const FRESH: bool, ID: Identity + 'w, W: wire::Spec + 'w + 'd>(
        self,
        _: Target<'d>,
        _: Flow,
        control: &mut crate::Control<'w, 'd, ID, W, impl Native<'d>>,
        _rearm: &mut Rearm<'_, 'd, ID>,
        _: (bool, bool),
        _driver: &mut Lifecycle<'d, impl Report<Event = crate::Reported>>,
    ) -> Result<Option<ControlRecv>, Disposition>
    where
        'd: 'w,
    {
        control.discard(Cause::transport(self));
        Ok(Some(ControlRecv::Failed(self)))
    }
}

impl<'d> Control<'d> for Retryable {
    fn result(&self) -> Result<Len, Errno> {
        Err((*self).into())
    }

    fn buffered(self, token: Target<'d>, flow: Flow) -> Buffered<'d> {
        Buffered(token, flow, Deferred::Starved(self))
    }

    fn apply<'w, const FRESH: bool, ID: Identity + 'w, W: wire::Spec + 'w + 'd>(
        self,
        token: Target<'d>,
        flow: Flow,
        _control: &mut crate::Control<'w, 'd, ID, W, impl Native<'d>>,
        rearm: &mut Rearm<'_, 'd, ID>,
        (arm, _): (bool, bool),
        driver: &mut Lifecycle<'d, impl Report<Event = crate::Reported>>,
    ) -> Result<Option<ControlRecv>, Disposition>
    where
        'd: 'w,
    {
        if arm {
            rearm.queue();
        }
        driver.received(token, flow, self.result());
        Ok(Some(ControlRecv::NoChunk))
    }
}

impl<'d> Control<'d> for Exhausted<'d> {
    const EXHAUSTED: bool = true;

    fn result(&self) -> Result<Len, Errno> {
        Err(Errno::NO_BUFFER_SPACE)
    }

    fn buffered(self, token: Target<'d>, flow: Flow) -> Buffered<'d> {
        Buffered(token, flow, Deferred::Exhausted(self))
    }

    fn apply<'w, const FRESH: bool, ID: Identity + 'w, W: wire::Spec + 'w + 'd>(
        self,
        token: Target<'d>,
        flow: Flow,
        (native, (_, fields)): &mut crate::Control<'w, 'd, ID, W, impl Native<'d>>,
        rearm: &mut Rearm<'_, 'd, ID>,
        (arm, end): (bool, bool),
        driver: &mut Lifecycle<'d, impl Report<Event = crate::Reported>>,
    ) -> Result<Option<ControlRecv>, Disposition>
    where
        'd: 'w,
    {
        let engine = &mut fields.engine;
        if engine.recv.arm.has_waiter() || (!FRESH && !end) {
            if arm {
                rearm.queue();
            }
            return Ok(None);
        }
        if !arm {
            driver.received(token, flow, self.result());
            return Ok(None);
        }
        let entry = match Registration::try_acquire(native.receiver()) {
            Ok(entry) => entry,
            Err(Absent) => {
                driver.received(token, flow, self.result());
                return Ok(None);
            }
        };
        match entry.exhausted(self) {
            Ok(Poll::Ready(trial)) => {
                if engine.recv.arm.probe().is_needed() {
                    trial.commit();
                    rearm.queue();
                }
            }
            Ok(Poll::Pending) => engine.recv.arm.wait(),
            Err((failed, stale)) => {
                driver.received(token, flow, failed.result());
                return Err(Disposition::Stale(stale));
            }
        }
        Ok(Some(ControlRecv::NoChunk))
    }
}
