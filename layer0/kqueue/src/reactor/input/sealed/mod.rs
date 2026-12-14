pub mod registry;
use registry::Kind;

use std::{ops::ControlFlow, os::fd::AsFd as _};

use crate::reactor::read::{Complete as _, Outcome};
use dope_sys::{
    Errno,
    io::{
        fd::Fd as _,
        reactor::{
            complete::{self, flags::Flow},
            ready::Fault,
        },
        socket::{Prepare as _, accept},
    },
};

use crate::{
    Backend,
    reactor::{
        State,
        input::{File, arm::fail},
        watch,
    },
    ring::{event::Event, sealed::slots::Slots},
    store::{done::Vacancy, table::Files},
};
use dope_sys::table::change::{Filter, Index};

fn finish(files: &mut Files<Slots>, poll: &mut watch::Poll<Slots, Fault>, id: File<Slots>) {
    if !poll.is_failed() {
        match files.tracked::<{ libc::EVFILT_READ }>(id) {
            Ok(Some(file)) => file.delete(),
            Ok(None) => {}
            Err(error) => {
                poll.fail(error.into());
            }
        }
    }
}

pub(crate) fn resume<T: complete::Token>(
    state: &mut State<T>,
    query: registry::Query<usize>,
    fault: Option<Errno>,
    vacant: Vacancy<'_, Event<T>>,
) -> ControlFlow<()> {
    let Some(owner) = state.reads.occupied(query) else {
        return ControlFlow::Continue(());
    };
    if let Some(errno) = fault {
        let slot = owner.remove();
        finish(&mut state.files, &mut state.poll, slot.file);
        vacant.push(fail(slot.key, slot.family(), errno));
        return ControlFlow::Continue(());
    }
    let Some(file) = owner.socket(&state.files, &mut state.poll) else {
        return ControlFlow::Break(());
    };
    let slot = owner.get();
    let outcome = 'done: {
        let datagram = match slot.kind {
            Kind::Accept((addr, flow)) => {
                let (failure, flow) = match crate::sealed::Peer::accept(file, addr) {
                    Err(accept::Error::Syscall(errno)) if errno.is_block() => {
                        break 'done Outcome::Rearm;
                    }
                    Err(error) => (error, flow),
                    Ok(accepted) => match state.files.establish(accepted) {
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
        let Some(lease) = state.recv.take() else {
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
            if let Some(file) = state
                .files
                .edit()
                .interest::<{ libc::EVFILT_READ }>(slot.file)
            {
                file.arm(libc::EV_ENABLE | libc::EV_DISPATCH, slot.key);
            } else {
                state
                    .poll
                    .fail(Index::new(slot.file.slot().into(), Filter::Read).into());
            }
        }
        Outcome::Yield => owner.enqueue::<0>(),
        Outcome::Blocked => owner.enqueue::<1>(),
        Outcome::Terminal => {
            let file = owner.remove().file;
            finish(&mut state.files, &mut state.poll, file);
        }
    }
    ControlFlow::Continue(())
}
