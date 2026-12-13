mod key;
mod kind;
pub mod registry;
mod slot;

pub(crate) use key::Key;
pub(in crate::reactor::input) use kind::Kind;
pub use slot::Slot;

use std::{ops::ControlFlow, os::fd::AsFd as _};

use crate::{
    reactor::{
        read::{Complete as _, Enabled, Outcome},
        ready::Poll as _,
    },
    table::{
        Files as _,
        registry::{Entry as _, Query},
    },
};
use dope_sys::{
    Errno,
    io::{
        fd::Fd as _,
        reactor::{
            complete::{self, Vacancy, flags::Flow},
            ready::{Failure as _, Fault},
        },
        socket::{Prepare as _, accept},
    },
    memory::buffer,
};

use crate::{
    Backend,
    reactor::{
        input::{Arm, arm::fail},
        watch,
    },
    ring::{event::Event, sealed::slots::Slots},
    store::buffer::ReceivePool,
};

type Watch = watch::Poll<Slots, Fault>;

pub(crate) struct Poll<'a, T, L> {
    arm: Arm<'a, Slots, Event<T>, Watch>,
    pool: &'a mut ReceivePool<L>,
    slot: Slot<Slots>,
}

impl<'a, T: complete::Token, L: buffer::Layout> Poll<'a, T, L> {
    pub(crate) fn new(
        arm: Arm<'a, Slots, Event<T>, Watch>,
        pool: &'a mut ReceivePool<L>,
        query: Query<Slot<Slots>>,
    ) -> Option<Self> {
        let slot = *arm.reads.get(query)?;
        Some(Self { arm, pool, slot })
    }

    pub(crate) fn dispatch(
        mut self,
        filter: i16,
        error: Option<Errno>,
        vacant: impl Vacancy<Event = Event<T>>,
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
        let _ = self.resume(vacant);
    }

    pub(crate) fn resume(self, vacant: impl Vacancy<Event = Event<T>>) -> ControlFlow<()> {
        let Self {
            mut arm,
            pool,
            slot,
        } = self;
        if arm.poll.is_failed() {
            return ControlFlow::Break(());
        }
        let file = match arm.files.try_socket(slot.file) {
            Ok(file) => file,
            Err(cause) => {
                arm.poll.fail(Fault::missing((), cause));
                return ControlFlow::Break(());
            }
        };
        let outcome = 'done: {
            let datagram = match slot.kind {
                Kind::Accept((addr, flow)) => {
                    let (failure, flow) = match crate::sealed::Peer::accept(file, addr) {
                        Err(accept::Error::Syscall(errno)) if errno.is_block() => {
                            break 'done Outcome::Rearm;
                        }
                        Err(error) => (error, flow),
                        Ok(accepted) => match arm.files.establish(accepted) {
                            Ok(accepted) => {
                                vacant.push(Event::accepted(slot.key, accepted, flow));
                                break 'done if flow == Flow::Last {
                                    Outcome::Terminal
                                } else {
                                    Outcome::Yield
                                };
                            }
                            Err(accepted) => (
                                accept::Error::Capacity {
                                    close: Backend::close(Backend::into_fd(accepted)),
                                },
                                Flow::Last,
                            ),
                        },
                    };
                    vacant.push(Event::rejected(slot.key, failure, flow));
                    break 'done if flow == Flow::Last {
                        Outcome::Terminal
                    } else {
                        Outcome::Rearm
                    };
                }
                Kind::Recv => None,
                Kind::Message(ticket) => Some(ticket),
            };
            let Some(lease) = pool.take() else {
                break 'done Outcome::Blocked;
            };
            match lease.receive(file.as_fd(), datagram) {
                Ok(Some(buffer)) => {
                    vacant.push(Event::selected(slot.key, buffer));
                    Outcome::Yield
                }
                Ok(None) => {
                    vacant.push(Event::control(slot.key, Ok(()), Flow::Last));
                    Outcome::Terminal
                }
                Err(errno) => {
                    if !errno.is_block() {
                        vacant.push(Event::control(slot.key, Err(errno), Flow::More));
                    }
                    Outcome::Rearm
                }
            }
        };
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
