mod key;
mod kind;
pub mod registry;
mod slot;

pub(crate) use key::Key;
pub(in crate::reactor::input) use kind::Kind;
pub use slot::Slot;

use std::{num, ops::ControlFlow, os::fd::AsFd as _};

use dope_sys::{
    Errno,
    io::{
        fd::Fd as _,
        reactor::{
            complete::Vacancy,
            read::{self, Complete as _, Enabled, Outcome},
            ready::{self, Failure as _, delivery::entry},
        },
        socket::{Prepare as _, Socket as _, accept},
    },
    memory,
    table::{
        Files as _,
        registry::{Entry as _, Query},
    },
};

use crate::{
    Backend,
    reactor::{
        entry::event::Event,
        input::{Arm, arm::fail},
    },
    store::{
        buffer::{Buffer, ReceivePool},
        table::Files,
    },
};

pub struct Poll<'a, C: read::Context, L: memory::raw::Layout, E, P> {
    arm: Arm<'a, C, E, P>,
    pool: &'a mut ReceivePool<L>,
    slot: Slot<C>,
}

type Reader<X> = <X as entry::Context>::Reader;
type Slots<X> = <Reader<X> as read::Context>::Slots;

impl<'a, X, L, P> Poll<'a, Reader<X>, L, Event<X, Buffer>, P>
where
    X: entry::Context,
    L: memory::raw::Layout,
    P: ready::Poll<
            Slots<X>,
            Files = Files<Slots<X>>,
            Failure: ready::Failure<Operation = <Reader<X> as read::Context>::Operation>,
        >,
{
    pub(crate) fn new(
        arm: Arm<'a, Reader<X>, Event<X, Buffer>, P>,
        pool: &'a mut ReceivePool<L>,
        query: Query<Slot<Reader<X>>>,
    ) -> Option<Self> {
        let slot = *arm.reads.get(query)?;
        Some(Self { arm, pool, slot })
    }

    pub(crate) unsafe fn dispatch(
        mut self,
        filter: i16,
        error: Option<Errno>,
        vacant: impl Vacancy<Event = Event<X, Buffer>>,
    ) {
        let fault = if filter != libc::EVFILT_READ {
            Some(Errno::PROTOCOL)
        } else {
            error
        };
        if let Some(errno) = fault {
            self.arm.finish(self.slot.id());
            vacant.push(fail(self.slot.key, self.slot.family(), errno));
            return;
        }
        // SAFETY: dispatch and resume have the same registered address and layout contract.
        let _ = unsafe { self.resume(vacant) };
    }

    pub(crate) unsafe fn resume(
        self,
        vacant: impl Vacancy<Event = Event<X, Buffer>>,
    ) -> ControlFlow<()> {
        let Self {
            mut arm,
            pool,
            slot,
        } = self;
        let outcome = arm.poll.execute(
            || {
                let file = arm.files.try_socket(slot.file)?;
                let datagram = match slot.kind {
                    Kind::Accept((addr, flow)) => {
                        // SAFETY: the registered owner retains exclusive address storage through completion.
                        let addr = addr.map(|mut addr| unsafe { addr.as_mut() });
                        let (failure, flow) = match file.accept(addr) {
                            Err(accept::Error::Syscall(errno)) if errno.is_block() => {
                                return Ok(Outcome::Rearm);
                            }
                            Err(error) => (error, flow),
                            Ok(accepted) => match arm.files.establish(accepted) {
                                Ok(accepted) => {
                                    vacant.push(Event::accepted(slot.key, accepted, flow));
                                    return Ok(if flow == X::LAST {
                                        Outcome::Terminal
                                    } else {
                                        Outcome::Yield
                                    });
                                }
                                Err(accepted) => (
                                    accept::Error::Capacity {
                                        close: Backend::close(Backend::into_fd(accepted)),
                                    },
                                    X::LAST,
                                ),
                            },
                        };
                        vacant.push(Event::rejected(slot.key, failure, flow));
                        return Ok(if flow == X::LAST {
                            Outcome::Terminal
                        } else {
                            Outcome::Rearm
                        });
                    }
                    Kind::Recv => false,
                    Kind::Message => true,
                };
                let Some(mut lease) = pool.take() else {
                    return Ok(Outcome::Blocked);
                };
                let file = file.as_fd();
                let received = if datagram {
                    // SAFETY: the registered datagram retains the admitted pool layout.
                    unsafe { crate::raw::datagram(file, lease.as_mut_slice()) }.map(Some)
                } else {
                    Backend::recv::<0, Errno>(file, lease.as_mut_slice())
                        .map(|bytes| num::NonZero::new(bytes.len()))
                };
                match received {
                    Ok(Some(len)) => {
                        vacant.push(Event::selected(slot.key, lease.complete(len), X::MORE));
                        Ok(Outcome::Yield)
                    }
                    Ok(None) => {
                        lease.cancel();
                        vacant.push(Event::control(slot.key, Ok(()), X::LAST));
                        Ok(Outcome::Terminal)
                    }
                    Err(errno) => {
                        lease.cancel();
                        if !errno.is_block() {
                            vacant.push(Event::control(slot.key, Err(errno), X::MORE));
                        }
                        Ok(Outcome::Rearm)
                    }
                }
            },
            |cause| P::Failure::missing(slot.kind.operation::<Reader<X>>(), cause),
        )?;
        match outcome {
            Outcome::Rearm => {
                if matches!(arm.enable(slot.file, slot.key), Enabled::Stale) {
                    arm.finish(slot.id());
                }
            }
            Outcome::Yield => arm.reads.enqueue::<0>(slot.index(), slot.id()),
            Outcome::Blocked => arm.reads.enqueue::<1>(slot.index(), slot.id()),
            Outcome::Terminal => arm.finish(slot.id()),
        }
        ControlFlow::Continue(())
    }
}
