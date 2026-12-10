use std::ptr;

use crate::{
    ProbeFault, error,
    reactor::{
        buffers::cleanup,
        ring::{
            Session,
            wait::{
                self, Owner as _,
                recovery::{Closed, Error, Pending, Recover, Retained},
            },
        },
    },
};
use dope_sys::{
    io::Close,
    kernel, memory,
    probe::{State, Stopped, cleanup::Failure},
    ring::map::Unmap,
    table::token,
};

enum Progress {
    Complete,
    Retained,
}

/// # Safety
/// The initialized recovery owner is exclusively borrowed and its destructor
/// is disarmed. `None` retains a live owner and `Some` consumes it.
pub(in crate::reactor::ring) unsafe fn advance<T: token::Codec, L: memory::raw::Canary, P: Copy>(
    state: *mut Recover<T, L, P>,
    mut report: impl FnMut(Error<T>),
) -> Option<P> {
    // SAFETY: the slot is exclusively owned; each path consumes or restores its payload.
    unsafe {
        let place = &raw mut (*state).state;
        let progress = match &mut *place {
            Pending::File(state) => retry(state, &mut report),
            Pending::Session(state) => retry(state, &mut report),
            Pending::Receive(state) => retry(state, &mut report),
            Pending::Socket(state) => retry(state, &mut report),
            Pending::Option(stopped) => {
                resume(place, ptr::from_mut(stopped), Pending::Socket, &mut report)
            }
            Pending::Cancel(stopped) => {
                resume(place, ptr::from_mut(stopped), Pending::Receive, &mut report)
            }
        };
        match progress {
            Progress::Complete => Some((*state).primary),
            Progress::Retained => None,
        }
    }
}

unsafe fn retry<T: token::Codec, S: Unmap<Error = kernel::Errno<error::Unmap>>>(
    state: &mut S,
    report: &mut impl FnMut(Error<T>),
) -> Progress {
    let place = ptr::from_mut(state);
    let (owner, cause) = unsafe { place.read() }.recover().into_parts();
    report(Failure::Storage(cause.into()));
    match owner.try_close() {
        Ok(()) => Progress::Complete,
        Err(state) => {
            unsafe { place.write(state) };
            Progress::Retained
        }
    }
}

unsafe fn resume<T: token::Codec, L: memory::raw::Canary, F>(
    place: *mut Pending<T, L>,
    stopped: *mut Stopped<Retained<T, F>, ProbeFault<T>>,
    closed: impl FnOnce(Closed<Session<T, cleanup::Pending, F>>) -> Pending<T, L>,
    report: &mut impl FnMut(Error<T>),
) -> Progress {
    let cause = unsafe { (*stopped).cause };
    let phase = unsafe { &raw mut (*stopped).state };
    report(Failure::Wait(cause));
    let state = match unsafe { &mut *phase } {
        State::Idle(state) => state,
        State::Active(state) => {
            let probe = state.probe;
            let ring = state.state.ring();
            if let Some(unread) = cause.unread()
                && let Err(cause) = wait::acknowledge(ring, probe, unread)
            {
                unsafe { (*stopped).cause = cause };
                return Progress::Retained;
            }
            if let Err(failed) = wait::cancel_active(ring, probe) {
                if matches!(failed.state, State::Idle(())) {
                    // SAFETY: terminal completion ends the active owner. Transfer
                    // its session to Idle without dropping the moved-out value.
                    let session = unsafe { ptr::read(&raw const state.state) };
                    unsafe { phase.write(State::Idle(session)) };
                }
                unsafe { (*stopped).cause = failed.cause };
                return Progress::Retained;
            }
            &mut state.state
        }
    };
    // SAFETY: the probe is terminal. The disarmed slot cannot drop this moved session.
    match unsafe { ptr::read(state) }.try_close() {
        Ok(()) => Progress::Complete,
        Err(state) => {
            unsafe { place.write(closed(state)) };
            Progress::Retained
        }
    }
}
