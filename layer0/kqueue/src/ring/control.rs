use crate::{reactor::ready::Poll as _, table::Files as _};
use dope_sys::{
    Errno,
    engine::Local,
    io::{
        reactor::{
            Full,
            complete::{self, Queue as _},
            ready::Fault,
            submit,
        },
        socket::{How, Socket as _},
    },
    memory::buffer,
    table::closed::File,
};
use o3::base::marker::ThreadBound;
use std::{os::fd::RawFd, task};

use crate::{
    Backend,
    ring::{Poll, Ring, Slot, event::Event, queue::post},
};

enum Action {
    Nop,
    Shutdown(Slot),
    Close(Slot),
}

pub struct Entry<T> {
    action: Action,
    token: T,
    _thread: ThreadBound,
}

impl<T> Entry<T> {
    fn new(action: Action, token: T) -> Self {
        Self {
            action,
            token,
            _thread: ThreadBound::NEW,
        }
    }
}

impl submit::Control for Backend {
    type Target = Slot;
    type Owned<T: complete::Token> = Entry<T>;
    type Poll<'a, T: complete::Token> = Poll<'a, T>;

    fn nop<T: complete::Token>(token: T) -> Entry<T> {
        Entry::new(Action::Nop, token)
    }

    fn close<T: complete::Token>(slot: Slot, token: T) -> Entry<T> {
        Entry::new(Action::Close(slot), token)
    }

    fn shutdown<T: complete::Token>(slot: Slot, token: T) -> Entry<T> {
        Entry::new(Action::Shutdown(slot), token)
    }
}

pub(super) fn submit<T: complete::Token, L: buffer::Receive, const N: usize>(
    ring: &mut Ring<T, L>,
    entries: &[Entry<T>; N],
) -> Result<(), Full> {
    let Ring { state, pending } = ring;
    let space = pending.available();
    if space < N {
        return Err(Full);
    }
    if space / 3 < N {
        let mut spare = space - N;
        for entry in entries {
            if let Action::Close(slot) = entry.action
                && let Some(fd) = state.files.raw(slot)
            {
                spare = spare.checked_sub(armed(state, fd)).ok_or(Full)?;
            }
        }
    }
    for entry in entries {
        let result = match entry.action {
            Action::Nop => Ok(()),
            Action::Shutdown(slot) => match state.files.borrow(slot) {
                Some(fd) => match Backend::shutdown::<Errno>(fd, How::BOTH) {
                    Ok(()) => continue,
                    Err(errno) if errno.is_not_conn() => continue,
                    Err(errno) => Err(errno),
                },
                None => Err(Errno::BAD_DESCRIPTOR),
            },
            Action::Close(slot) => {
                if let Some(fd) = state.files.raw(slot) {
                    detach::<false, _, _>(state, pending, fd);
                }
                match state.files.close(slot) {
                    File::Closed(result) => result,
                    File::Missing(errno) => {
                        state.poll.fail(Fault::Missing(errno));
                        continue;
                    }
                }
            }
        };
        post(pending, &mut state.poll, Event::sync(entry.token, result));
    }
    Ok(())
}

fn armed<T, L>(state: &crate::reactor::State<T, L>, fd: RawFd) -> usize {
    usize::from(state.reads.has_fd(fd)) + usize::from(state.retries.has_fd(fd))
}

fn detach<const SOLO: bool, T: complete::Token, L: buffer::Receive>(
    state: &mut crate::reactor::State<T, L>,
    pending: &mut super::Done<T>,
    fd: RawFd,
) {
    let read = match state.reads.remove_fd(fd, &mut state.files) {
        Ok(target) => target,
        Err(cause) => {
            state.poll.fail(cause.into());
            None
        }
    };
    let write = state.write().take_fd(fd);
    for target in read.into_iter().chain(write.continue_value().flatten()) {
        pending.suppress(target);
        let event = Event::new(T::decode(target as u64), Err(Errno::CANCELED));
        let event = if SOLO {
            event.with(Local::Terminal)
        } else {
            event
        };
        post(pending, &mut state.poll, event);
    }
}

pub(super) fn retire<T: complete::Token, L: buffer::Receive>(
    ring: &mut Ring<T, L>,
    slot: Slot,
) -> Result<task::Poll<Option<Errno>>, Fault> {
    let Ring { state, pending } = ring;
    state.poll.check()?;
    if let Some(fd) = state.files.raw(slot) {
        let space = pending.available();
        if space < 2 && space < armed(state, fd) {
            return Ok(task::Poll::Pending);
        }
        detach::<true, _, _>(state, pending, fd);
        state.poll.check()?;
    }
    match state.files.close(slot) {
        File::Closed(result) => Ok(task::Poll::Ready(result.err())),
        File::Missing(errno) => Err(state.poll.fail(Fault::Missing(errno))),
    }
}
