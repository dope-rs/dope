use std::{ops::ControlFlow, os::fd::AsFd as _};

use dope_core::{
    Errno,
    platform::{affinity::Cpu, poll, signal, thread},
};
use o3::alloc;

use crate::process::{failure::bus, lifecycle};

use super::task::{Output, Parent, Task};

type Parents<'a, I, E, X> = &'a [thread::Slot<Task<I, E, X>, Output<X>, Parent>];
type Message = (Cpu, Result<bus::Event, bus::Read>);

pub(super) struct Buses<'a, I, E, X, const SIGNAL: bool> {
    entries: poll::Set<'a>,
    parents: Parents<'a, I, E, X>,
}

fn main(parent: &Parent) -> &lifecycle::Main {
    // SAFETY: Buses retains every admitted Main; stop and handoff require
    // exclusive access to parents after this shared loan ends.
    unsafe { parent.main.as_slice().get_unchecked(0) }
}

impl<'a, I, E, X> Buses<'a, I, E, X, true> {
    /// # Safety
    /// Every parent retains its Main throughout this loan.
    pub(super) unsafe fn running(
        signal: &'a signal::Source<'_>,
        parents: Parents<'a, I, E, X>,
    ) -> Result<Self, alloc::Error> {
        let entries = poll::Set::try_new(
            std::iter::once(signal.as_fd()),
            parents.iter().map(|slot| main(slot.parent()).as_fd()),
        )?;
        Ok(Self { entries, parents })
    }

    pub(super) fn poll(&mut self, timeout: i32) -> Result<Option<ControlFlow<(), Message>>, Errno> {
        let Some(entry) = next(&mut self.entries, timeout)? else {
            return Ok(None);
        };
        if entry.index() == 0 {
            return Ok(Some(ControlFlow::Break(())));
        }
        Ok(Some(ControlFlow::Continue(receive::<I, E, X, true>(
            self.parents,
            entry,
        ))))
    }

    pub(super) fn wait(mut self) -> Result<ControlFlow<(), Message>, Errno> {
        let index = loop {
            if let Some(entry) = next(&mut self.entries, -1)? {
                break entry.index();
            }
        };
        let Self { entries, parents } = self;
        drop(entries);
        if index == 0 {
            return Ok(ControlFlow::Break(()));
        }
        let parent = parent::<I, E, X, true>(parents, index);
        Ok(ControlFlow::Continue((parent.cpu, main(parent).recv())))
    }
}

impl<'a, I, E, X> Buses<'a, I, E, X, false> {
    /// # Safety
    /// Every successful stop restored a Main retained throughout this loan.
    pub(super) unsafe fn stopped(parents: Parents<'a, I, E, X>) -> Result<Self, alloc::Error> {
        let entries = poll::Set::try_new(
            std::iter::empty(),
            parents.iter().map(|slot| main(slot.parent()).as_fd()),
        )?;
        Ok(Self { entries, parents })
    }

    pub(super) fn poll(&mut self, timeout: i32) -> Result<Option<Message>, Errno> {
        Ok(next(&mut self.entries, timeout)?
            .map(|entry| receive::<I, E, X, false>(self.parents, entry)))
    }
}

fn next<'fd, 'poll>(
    entries: &'poll mut poll::Set<'fd>,
    timeout: i32,
) -> Result<Option<poll::Ready<'poll, 'fd>>, Errno> {
    match entries.poll(timeout) {
        Err(error) if error.is_intr() => Ok(None),
        result => result,
    }
}

fn receive<I, E, X, const SIGNAL: bool>(
    parents: Parents<'_, I, E, X>,
    entry: poll::Ready<'_, '_>,
) -> Message {
    let parent = parent::<I, E, X, SIGNAL>(parents, entry.index());
    let event = main(parent).recv();
    if !SIGNAL && matches!(event, Ok(bus::Event::Done)) {
        entry.retire();
    }
    (parent.cpu, event)
}

fn parent<'a, I, E, X, const SIGNAL: bool>(
    parents: Parents<'a, I, E, X>,
    index: usize,
) -> &'a Parent {
    // SAFETY: this exact Set was built from parents; its signal branch was
    // handled first, and retirement never changes registration indices.
    unsafe { parents.get_unchecked(index - usize::from(SIGNAL)) }.parent()
}
