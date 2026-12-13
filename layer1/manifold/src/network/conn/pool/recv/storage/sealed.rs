use crate::{
    Control,
    network::{
        conn::{Cause, Rearm, setup::Native, slot::types::Access as _},
        wire,
    },
};
use dope_core::{
    driver::{
        self,
        receive::{Absent, Registration},
        result::{SubmitCause, SubmitError},
        retained::flight,
        route::{self, Identity},
    },
    io::socket,
};
use o3::depot::queue::resident::fifo::State;
use std::task::Poll;

pub(in crate::network::conn::pool::recv) fn arm<
    'w,
    'd: 'w,
    ID: Identity + 'w,
    W: wire::Spec + 'w,
    const RETRY: bool,
>(
    control: &mut Control<'w, 'd, ID, W, impl Native<'d>>,
    target: route::Target<'d, ID>,
    slots: &flight::raw::Slots<'d, ID>,
    ctx: &mut driver::Local<'d>,
) -> Result<Rearm, SubmitError> {
    let (native, (_, fields)) = control;
    if RETRY && !fields.engine.recv.is_armable(fields.is_recv_done()) {
        return Ok(Rearm::Idle);
    }
    if fields.engine.recv.is_armed() || (!RETRY && fields.is_recv_done()) {
        return Ok(Rearm::Idle);
    }
    let recv = &mut fields.engine.recv;
    if !RETRY && recv.is_paused() {
        recv.defer();
        return Ok(Rearm::Idle);
    }
    let Some(fd) = native.fd() else {
        return Ok(Rearm::Idle);
    };
    let probe = match recv.arm.resume() {
        Some(resume) => {
            match Registration::try_acquire(socket::raw::Endpoint::receiver(fd))
                .map(Registration::resume)
            {
                Ok(Ok(Poll::Ready(probe))) => {
                    resume.commit();
                    Some(probe)
                }
                Ok(Ok(Poll::Pending)) => {
                    resume.wait();
                    return Ok(Rearm::Idle);
                }
                Ok(Err(State::Gone | State::Waiting | State::Granted | State::Stale))
                | Err(Absent) => {
                    resume.cancel();
                    None
                }
            }
        }
        None => None,
    };
    // SAFETY: the connection row retains this socket until the receive retires.
    let op = match unsafe { socket::raw::Endpoint::submit_recv(fd, ctx, slots, target) } {
        Ok(op) => op,
        Err(error) => match error.cause() {
            SubmitCause::Full => {
                recv.defer();
                return Ok(Rearm::Needed);
            }
            SubmitCause::Reactor(_) => {
                control.discard(Cause::Transport);
                return Err(error);
            }
            SubmitCause::IdentityExhausted => {
                control.discard(Cause::Capacity);
                return Err(error);
            }
        },
    };
    recv.armed(op);
    if let Some(probe) = probe {
        probe.commit();
    }
    Ok(Rearm::Idle)
}
