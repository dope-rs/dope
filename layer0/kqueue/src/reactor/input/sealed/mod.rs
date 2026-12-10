mod key;
mod kind;
pub mod registry;
mod slot;

pub(crate) use key::Key;
pub(in crate::reactor::input) use kind::Kind;
pub use slot::Slot;

use std::{ops::ControlFlow, os::fd::AsFd as _};

use dope_sys::{
    Buffer as _, Errno,
    io::{
        fd::Fd as _,
        reactor::{
            complete::Vacancy,
            read::{self, Enabled, Outcome},
            ready::{self, Failure as _},
        },
        socket::{Prepare as _, accept},
    },
    memory::{self, buffer::Pool as _},
    table::{
        self, Files as _,
        registry::{Entry as _, Query},
    },
};

use crate::{
    Backend,
    reactor::input::{Arm, arm::fail},
    store::{
        buffer::{Buffer, ReceivePool},
        table::Files,
    },
};

pub struct Poll<'a, C: read::Context, L: memory::raw::Layout, E, P> {
    arm: Arm<'a, C, E, P>,
    pool: &'a ReceivePool<L>,
    slot: Slot<C>,
}

impl<'a, C, L, E, P> Poll<'a, C, L, E, P>
where
    C: read::Context,
    L: memory::raw::Layout,
    E: read::Complete<
            Key = C::Key,
            Flow = C::Flow,
            Accepted = <C::Slots as table::raw::Slots>::Accepted,
            Buffer = Buffer,
        >,
    P: ready::Poll<
            C::Slots,
            Files = Files<C::Slots>,
            Failure: ready::Failure<Operation = C::Operation>,
        >,
{
    pub(crate) fn new(
        arm: Arm<'a, C, E, P>,
        pool: &'a ReceivePool<L>,
        query: Query<Slot<C>>,
    ) -> Option<Self> {
        let slot = *arm.reads.get(query)?;
        Some(Self { arm, pool, slot })
    }

    pub(crate) unsafe fn dispatch(
        mut self,
        filter: i16,
        error: Option<Errno>,
        vacant: impl Vacancy<Event = E>,
    ) {
        let fault = if filter != libc::EVFILT_READ {
            Some(Errno::PROTOCOL)
        } else {
            error
        };
        if let Some(errno) = fault {
            self.arm.finish(self.slot.id());
            fail(self.slot.key, self.slot.family(), errno, vacant);
            return;
        }
        // SAFETY: dispatch and resume have the same registered address and layout contract.
        let _ = unsafe { self.resume(vacant) };
    }

    pub(crate) unsafe fn resume(self, vacant: impl Vacancy<Event = E>) -> ControlFlow<()> {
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
                        let failure = match file.accept(addr) {
                            Err(accept::Error::Syscall(errno)) if errno.is_block() => {
                                return Ok(Outcome::Rearm);
                            }
                            Err(error) => error,
                            Ok(accepted) => match arm.files.establish(accepted) {
                                Ok(accepted) => {
                                    vacant.push(E::accepted(slot.key, accepted, flow));
                                    return Ok(if flow == E::LAST {
                                        Outcome::Terminal
                                    } else {
                                        Outcome::Yield
                                    });
                                }
                                Err(accepted) => accept::Error::Capacity {
                                    close: Backend::close(Backend::into_fd(accepted)),
                                },
                            },
                        };
                        vacant.push(E::rejected(slot.key, failure, flow));
                        return Ok(if flow == E::LAST {
                            Outcome::Terminal
                        } else {
                            Outcome::Rearm
                        });
                    }
                    Kind::Recv => false,
                    Kind::Message => true,
                };
                let Some(mut buffer) = pool.take() else {
                    return Ok(Outcome::Blocked);
                };
                let file = file.as_fd();
                let received = if datagram {
                    // SAFETY: the registered datagram retains the admitted pool layout.
                    unsafe { crate::raw::datagram(file, buffer.output()) }
                        .map(ControlFlow::Continue)
                } else {
                    crate::raw::stream(file, buffer.output())
                };
                match received {
                    Ok(ControlFlow::Continue(())) => {
                        vacant.push(E::received(slot.key, buffer, E::MORE));
                        Ok(Outcome::Yield)
                    }
                    Ok(ControlFlow::Break(())) => {
                        drop(buffer);
                        vacant.push(E::control(slot.key, Ok(()), E::LAST));
                        Ok(Outcome::Terminal)
                    }
                    Err(errno) => {
                        drop(buffer);
                        if !errno.is_block() {
                            vacant.push(E::control(slot.key, Err(errno), E::MORE));
                        }
                        Ok(Outcome::Rearm)
                    }
                }
            },
            |cause| P::Failure::missing(slot.kind.operation::<C>(), cause),
        )?;
        match outcome {
            Outcome::Rearm => {
                if matches!(arm.enable(slot.file, slot.key), Enabled::Stale) {
                    arm.finish(slot.id());
                }
            }
            Outcome::Yield | Outcome::Blocked => {
                arm.reads.enqueue(slot.index(), slot.id());
                if outcome == Outcome::Blocked {
                    return ControlFlow::Break(());
                }
            }
            Outcome::Terminal => arm.finish(slot.id()),
        }
        ControlFlow::Continue(())
    }
}
