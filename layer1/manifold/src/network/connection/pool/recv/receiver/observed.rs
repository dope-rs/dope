use dope_core::{
    driver::{self, route, route::Identity},
    io::event::{batch::Flow, net::recv as native},
};

use crate::network::{
    connection::{
        event,
        pool::{pending, recv},
        slot::{self, types},
    },
    wire,
};

pub(crate) fn observe<
    'w,
    'd: 'w,
    const FRESH: bool,
    const EOF: bool,
    ID: Identity + 'w,
    W: wire::Spec + 'w + 'd,
    T: Control<'d, EOF>,
>(
    control: &mut types::Control<'w, 'd, ID, W>,
    pending: pending::Handle<'_, 'd, ID>,
    token: route::Erased<'d, route::kind::Recv>,
    flow: Flow,
) -> Result<Option<(bool, bool, bool, bool)>, event::Disposition> {
    let close = control.is_closing();
    let stop = control.is_recv_done();
    let (mut arm, probe) = if FRESH {
        let Some(seen) = control.engine.operations.observe_recv(token, flow, stop) else {
            return Err(event::Disposition::Drop);
        };
        (seen.rearm().is_needed(), seen.is_probe())
    } else {
        (control.engine.operations.recv.is_armable(stop), false)
    };
    let end = !control.engine.operations.recv.is_armed();
    if probe && !T::EXHAUSTED {
        control
            .engine
            .settle_probe()
            .map_err(event::Disposition::Stale)?;
        arm = control.engine.operations.recv.is_armable(stop);
    } else if probe {
        arm = !stop;
    }
    if close && end {
        pending.wake();
    }
    if stop && !T::FAILED {
        return Ok(None);
    }
    let close = close && !control.terminal.has_eof();
    let paused = control.terminal.has_eof()
        || (control.engine.operations.recv.is_paused()
            && !close
            && !control.terminal.is_read_done());
    Ok(Some((arm, end, paused, FRESH && !close)))
}

pub(crate) trait Control<'d, const EOF: bool>: Sized {
    const EXHAUSTED: bool = false;
    const FAILED: bool = false;
    const REPORT_STOP: bool = true;

    fn result(&self) -> Result<dope_core::io::transfer::Len, dope_core::Errno>;

    fn queued<R>(value: native::Completion<'d, route::Route, Self>) -> event::Completion<'d, R>;

    fn apply<'w, const FRESH: bool, ID: Identity + 'w, W: wire::Spec + 'w + 'd>(
        self,
        control: &mut types::Control<'w, 'd, ID, W>,
        rearm: &mut recv::Rearm<'_, 'd, ID>,
        token: route::Erased<'d, route::kind::Recv>,
        flow: Flow,
        arm: bool,
        end: bool,
        driver: &mut driver::life::Lifecycle<'d, impl dope_core::io::Report>,
    ) -> Result<Option<event::ControlRecv>, event::Disposition>
    where
        'd: 'w;
}

impl<'d, const EOF: bool> Control<'d, EOF> for () {
    const REPORT_STOP: bool = false;

    fn result(&self) -> Result<dope_core::io::transfer::Len, dope_core::Errno> {
        if EOF {
            Ok(dope_core::io::transfer::Len::ZERO)
        } else {
            Err(dope_core::Errno::CANCELED)
        }
    }

    fn queued<R>(value: native::Completion<'d, route::Route, Self>) -> event::Completion<'d, R> {
        if EOF {
            event::Completion::Eof(value)
        } else {
            event::Completion::Cancelled(value)
        }
    }

    fn apply<'w, const FRESH: bool, ID: Identity + 'w, W: wire::Spec + 'w + 'd>(
        self,
        control: &mut types::Control<'w, 'd, ID, W>,
        rearm: &mut recv::Rearm<'_, 'd, ID>,
        _token: route::Erased<'d, route::kind::Recv>,
        _flow: Flow,
        arm: bool,
        end: bool,
        _driver: &mut driver::life::Lifecycle<'d, impl dope_core::io::Report>,
    ) -> Result<Option<event::ControlRecv>, event::Disposition>
    where
        'd: 'w,
    {
        let next = if EOF {
            control.recv_eof()
        } else {
            control.cancelled(end, arm)
        };
        Ok(Some(finish(rearm, next)))
    }
}

impl<'d, const EOF: bool> Control<'d, EOF> for dope_core::Errno {
    const FAILED: bool = true;

    fn result(&self) -> Result<dope_core::io::transfer::Len, dope_core::Errno> {
        Err(*self)
    }

    fn queued<R>(value: native::Completion<'d, route::Route, Self>) -> event::Completion<'d, R> {
        event::Completion::Failed(value)
    }

    fn apply<'w, const FRESH: bool, ID: Identity + 'w, W: wire::Spec + 'w + 'd>(
        self,
        control: &mut types::Control<'w, 'd, ID, W>,
        rearm: &mut recv::Rearm<'_, 'd, ID>,
        _token: route::Erased<'d, route::kind::Recv>,
        _flow: Flow,
        _arm: bool,
        _end: bool,
        _driver: &mut driver::life::Lifecycle<'d, impl dope_core::io::Report>,
    ) -> Result<Option<event::ControlRecv>, event::Disposition>
    where
        'd: 'w,
    {
        Ok(Some(finish(rearm, control.recv_failed(self))))
    }
}

impl<'d, const EOF: bool> Control<'d, EOF> for native::Retryable {
    fn result(&self) -> Result<dope_core::io::transfer::Len, dope_core::Errno> {
        Err((*self).into())
    }

    fn queued<R>(value: native::Completion<'d, route::Route, Self>) -> event::Completion<'d, R> {
        event::Completion::Starved(value)
    }

    fn apply<'w, const FRESH: bool, ID: Identity + 'w, W: wire::Spec + 'w + 'd>(
        self,
        _control: &mut types::Control<'w, 'd, ID, W>,
        rearm: &mut recv::Rearm<'_, 'd, ID>,
        token: route::Erased<'d, route::kind::Recv>,
        flow: Flow,
        arm: bool,
        _end: bool,
        driver: &mut driver::life::Lifecycle<'d, impl dope_core::io::Report>,
    ) -> Result<Option<event::ControlRecv>, event::Disposition>
    where
        'd: 'w,
    {
        let next = finish(rearm, slot::Control::NoChunk { needs_rearm: arm });
        driver.received(token, flow, Err(self.into()));
        Ok(Some(next))
    }
}

impl<'d, const EOF: bool> Control<'d, EOF> for driver::receive::Exhausted<'d> {
    const EXHAUSTED: bool = true;

    fn result(&self) -> Result<dope_core::io::transfer::Len, dope_core::Errno> {
        Err(dope_core::Errno::NO_BUFFER_SPACE)
    }

    fn queued<R>(value: native::Completion<'d, route::Route, Self>) -> event::Completion<'d, R> {
        event::Completion::Exhausted(value)
    }

    fn apply<'w, const FRESH: bool, ID: Identity + 'w, W: wire::Spec + 'w + 'd>(
        self,
        control: &mut types::Control<'w, 'd, ID, W>,
        rearm: &mut recv::Rearm<'_, 'd, ID>,
        token: route::Erased<'d, route::kind::Recv>,
        flow: Flow,
        arm: bool,
        end: bool,
        driver: &mut driver::life::Lifecycle<'d, impl dope_core::io::Report>,
    ) -> Result<Option<event::ControlRecv>, event::Disposition>
    where
        'd: 'w,
    {
        exhausted::<FRESH, ID, W>(control, rearm, self, token, flow, arm, end, driver)
    }
}

fn finish<'d, ID: Identity>(
    rearm: &mut crate::network::connection::pool::recv::Rearm<'_, 'd, ID>,
    next: crate::network::connection::slot::Control,
) -> event::ControlRecv {
    use crate::network::connection::slot::Control;
    match next {
        Control::Eof => event::ControlRecv::Eof,
        Control::Cancelled => event::ControlRecv::Cancelled,
        Control::Failed(error) => event::ControlRecv::Failed(error),
        Control::NoChunk { needs_rearm } => {
            if needs_rearm {
                rearm.queue();
            }
            event::ControlRecv::NoChunk
        }
    }
}

pub(crate) fn exhausted<
    'w,
    'd: 'w,
    const FRESH: bool,
    ID: Identity + 'w,
    W: wire::Spec + 'w + 'd,
>(
    control: &mut types::Control<'w, 'd, ID, W>,
    rearm: &mut crate::network::connection::pool::recv::Rearm<'_, 'd, ID>,
    proof: dope_core::driver::receive::Exhausted<'d>,
    token: route::Erased<'d, route::kind::Recv>,
    flow: Flow,
    arm: bool,
    end: bool,
    driver: &mut dope_core::driver::life::Lifecycle<'d, impl dope_core::io::Report>,
) -> Result<Option<event::ControlRecv>, event::Disposition> {
    use dope_core::driver::receive::{Absent, Registration};
    use std::task::Poll;

    let engine = &mut control.engine;
    if engine.operations.recv.exhaustion().has_waiter() || (!FRESH && !end) {
        if arm {
            rearm.queue();
        }
        return Ok(None);
    }
    if !arm {
        driver.received(token, flow, Err(dope_core::Errno::NO_BUFFER_SPACE));
        return Ok(None);
    }
    let registration = match Registration::try_acquire(engine.ready_handle().target()) {
        Ok(registration) => registration,
        Err(Absent) => {
            driver.received(token, flow, Err(dope_core::Errno::NO_BUFFER_SPACE));
            return Ok(None);
        }
    };
    match registration.exhausted(proof) {
        Ok(Poll::Ready(trial)) => {
            if engine.operations.recv.exhaustion().try_probe().is_started() {
                trial.commit();
                rearm.queue();
            }
        }
        Ok(Poll::Pending) => engine.operations.recv.exhaustion().pending(),
        Err((_, stale)) => {
            driver.received(token, flow, Err(dope_core::Errno::NO_BUFFER_SPACE));
            return Err(event::Disposition::Stale(stale));
        }
    }
    Ok(Some(event::ControlRecv::NoChunk))
}
