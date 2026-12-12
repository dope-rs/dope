use std::ptr;

use dope_sys::{
    io::{Close, Retry as _},
    memory,
    probe::cleanup::Failure,
    ring::{create, map},
    table::token,
};
use o3::mem::slot::{self, Occupied};

use crate::{
    BufferBuild, Fault, Primary,
    reactor::{
        mappings,
        ring::{
            teardown::{
                Closed, Open, Pending, Provided, Registration, Resources, State, close_buffers,
            },
            wait::recovery,
        },
    },
};

impl<T: token::Codec, L: memory::raw::Canary, P: Copy + From<Primary> + From<memory::Error>>
    memory::Cleanup<P> for Resources<T, L, P>
{
    type Error = Fault<T>;

    fn try_close<'p>(
        state: Occupied<'p, Self>,
        mut report: impl FnMut(Fault<T>),
    ) -> Result<P, Occupied<'p, Self>> {
        let mut slot = state.into_uninit();
        // SAFETY: the initialized owner is exclusively borrowed and its destructor
        // is disarmed. Every moved payload is completed or restored.
        let primary = unsafe {
            let place = &raw mut (*slot.get_mut().as_mut_ptr()).0;
            match &mut *place {
                State::Ring(state) => {
                    let dst = ptr::from_mut(state);
                    let closed = dst.read().retry(|cause| {
                        report(create::Failure::Storage(map::Storage::Ring(cause)));
                    });
                    restore(dst, closed).map(|cause| Primary::Ring(cause).into())
                }
                State::Probe(state) => recovery::raw::advance(ptr::from_mut(state), |cause| {
                    report(probe_error(cause));
                }),
                State::Unbound(pending) => advance(ptr::from_mut(pending), &mut report),
                State::Bound { pending, context } => {
                    match advance(ptr::from_mut(pending), &mut report) {
                        Some(primary) => {
                            match close_buffers(primary, ptr::read(context).try_close()) {
                                Ok(primary) => Some(primary),
                                Err(buffers) => {
                                    place.write(State::Unbound(Pending::Buffers(buffers)));
                                    None
                                }
                            }
                        }
                        None => None,
                    }
                }
            }
        };
        match primary {
            Some(primary) => Ok(primary),
            // SAFETY: an incomplete retry restores every live payload in this slot.
            None => Err(unsafe { slot::raw::Init::assume_init(slot) }),
        }
    }

    fn primary(&self) -> P {
        match &self.0 {
            State::Ring(state) => Primary::Ring(memory::Cleanup::primary(state)).into(),
            State::Probe(state) => state.primary(),
            State::Unbound(pending) | State::Bound { pending, .. } => pending.primary(),
        }
    }

    fn failure(&self) -> Fault<T> {
        match &self.0 {
            State::Ring(state) => {
                create::Failure::Storage(map::Storage::Ring(memory::Cleanup::failure(state)))
            }
            State::Probe(state) => probe_error(state.failure()),
            State::Unbound(pending) | State::Bound { pending, .. } => pending.failure(),
        }
    }
}

/// # Safety
/// The initialized payload is exclusively borrowed with its destructor
/// disarmed. `None` keeps a live payload and `Some` consumes it completely.
unsafe fn advance<T: token::Codec, P: Copy + From<Primary> + From<memory::Error>>(
    place: *mut Pending<T, P>,
    report: &mut impl FnMut(Fault<T>),
) -> Option<P> {
    unsafe {
        match &mut *place {
            Pending::Buffers(state) => {
                let dst = ptr::from_mut(state);
                restore(dst, buffer(dst.read(), report))
            }
            Pending::Open(Open { ring, buffers }) => {
                let dst = ptr::from_mut(buffers);
                let primary = restore(dst, buffer(dst.read(), report))?;
                match ptr::read(ring).try_close() {
                    Ok(()) => Some(primary),
                    Err(current) => {
                        place.write(Pending::Raw(Closed { primary, current }));
                        None
                    }
                }
            }
            Pending::Raw(Closed { primary, current }) => {
                let dst = ptr::from_mut(current);
                let (owner, cause) = dst.read().recover().into_parts();
                report(create::Failure::Storage(cause.into()));
                restore(dst, owner.try_close())?;
                Some(*primary)
            }
            Pending::Provided(Provided {
                primary,
                current,
                buffers,
            }) => {
                let dst = ptr::from_mut(current);
                let (owner, cause) = dst.read().recover().into_parts();
                report(create::Failure::Storage(cause));
                restore(dst, owner.try_close())?;
                finish(place, *primary, ptr::read(buffers))
            }
            Pending::Registration(Registration { current, buffers }) => {
                let dst = ptr::from_mut(current);
                let closed = dst.read().retry(|cause| {
                    report(create::Failure::Storage(map::Storage::Ring(cause)));
                });
                let cause = restore(dst, closed)?;
                finish(place, Primary::Register(cause).into(), ptr::read(buffers))
            }
        }
    }
}

unsafe fn finish<T, P>(
    place: *mut Pending<T, P>,
    primary: P,
    buffers: mappings::Region,
) -> Option<P> {
    match close_buffers(primary, buffers.try_close()) {
        Ok(primary) => Some(primary),
        Err(buffers) => {
            unsafe { place.write(Pending::Buffers(buffers)) };
            None
        }
    }
}

unsafe fn restore<S, R>(place: *mut S, result: Result<R, S>) -> Option<R> {
    match result {
        Ok(value) => Some(value),
        Err(state) => {
            unsafe { place.write(state) };
            None
        }
    }
}

fn buffer<T: token::Codec, P>(
    state: BufferBuild<P>,
    report: &mut impl FnMut(Fault<T>),
) -> Result<P, BufferBuild<P>> {
    let (cleanup, primary) = state.into_parts();
    let (owner, cause) = cleanup.recover().into_parts();
    report(create::Failure::Memory(cause));
    match owner.try_close() {
        Ok(()) => Ok(primary),
        Err(cleanup) => Err(BufferBuild::new(cleanup, primary)),
    }
}

fn probe_error<S, W>(cause: Failure<S, W>) -> create::Failure<S, W> {
    match cause {
        Failure::Storage(error) => create::Failure::Storage(error),
        Failure::Wait(error) => create::Failure::Wait(error),
    }
}
