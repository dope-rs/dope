use std::{cell::Cell, time::Duration};

use crate::{
    reactor::ready::{Poll as _, delivery::Event as _},
    table::{Files as _, change::Changes as _, registry::Query},
};
use crate::{
    reactor::{CAPACITY, watch::Poll},
    ring::{Ring, event::Event, sealed::slots::Slots},
};
use dope_sys::{
    Errno,
    engine::register::Interest,
    io::reactor::{
        complete::{self, Queue as _, Vacancy as _},
        ready::{Cause, Fault},
    },
    memory::buffer,
};
use o3::mem::{Lease, quota};

mod chain;
mod release;
mod service;
pub(crate) mod slots;

type Values<const N: usize> = [Cell<libc::c_int>; N];

#[derive(Clone, Copy)]
enum Lane {
    Resume,
    Changes,
    Ready,
}

pub(super) fn acquire<T: complete::Token, L: buffer::Receive>(
    ring: &mut Ring<T, L>,
) -> Result<(), Fault> {
    let lanes = [Lane::Resume, Lane::Changes, Lane::Ready];
    let first = ring.state.poll.next_lane();
    for lane in lanes.into_iter().cycle().skip(first).take(lanes.len()) {
        match lane {
            Lane::Resume => {
                for _ in 0..ring.pending.available() {
                    let Some(vacant) = ring.pending.vacant() else {
                        break;
                    };
                    let Some(item) = ring.state.reads.next(ring.state.recv.has_free()) else {
                        break;
                    };
                    if let Some(read) = ring.state.poll(Query::Exact(item))
                        && read.resume(vacant).is_break()
                    {
                        ring.state.poll.check()?;
                        break;
                    }
                }
            }
            Lane::Changes => {
                if ring.state.has_changes() {
                    flush(ring)?;
                }
            }
            Lane::Ready => service(ring, Some(Duration::ZERO), 0, CAPACITY)?,
        }
    }
    Ok(())
}

pub(super) fn wait<T: complete::Token, L: buffer::Receive>(
    ring: &mut Ring<T, L>,
    timeout: Option<Duration>,
) -> Result<(), Fault> {
    service(ring, timeout, ring.state.files.changes().len(), CAPACITY)
}

pub(super) fn flush<T: complete::Token, L: buffer::Receive>(
    ring: &mut Ring<T, L>,
) -> Result<(), Fault> {
    service(
        ring,
        Some(Duration::ZERO),
        ring.state.files.changes().len(),
        0,
    )
}

fn service<T: complete::Token, L: buffer::Receive>(
    ring: &mut Ring<T, L>,
    timeout: Option<Duration>,
    changes: usize,
    limit: usize,
) -> Result<(), Fault> {
    let budget = quota::Ledger::<()>::new(changes);
    poll(ring, timeout, budget.lease_up(usize::MAX), limit)
}

pub(super) fn poll<T: complete::Token, L: buffer::Receive>(
    ring: &mut Ring<T, L>,
    timeout: Option<Duration>,
    mut edits: Lease<quota::Return<'_, (), usize>>,
    limit: usize,
) -> Result<(), Fault> {
    let limit = limit.min(ring.pending.available());
    if edits.remaining() == 0 && limit == 0 {
        return ring.state.poll.check();
    }
    let mut storage = Poll::<Slots, Fault>::storage();
    let state = &mut ring.state;
    let events = state
        .poll
        .wait(&mut state.files, &mut storage, limit, timeout, &mut edits)?;
    for event in events {
        let vacant = ring
            .pending
            .vacant()
            .ok_or(Cause::Wait(Errno::NO_BUFFER_SPACE))?;
        let error = event.error();
        let filter = event.filter();
        let key = event.data();
        if filter == libc::EVFILT_WRITE {
            state.write().dispatch(key, error, vacant);
        } else if let Some((token, interest)) = state.source
            && token.encode() as usize == key
        {
            if matches!(interest, Interest::Readable) || event.is_eof() || error.is_some() {
                vacant.push(Event::new(token, Ok(1)));
            }
        } else if let Some(read) = state.poll(Query::Echo(key)) {
            read.dispatch(filter, error, vacant);
        }
        state.poll.check()?;
    }
    Ok(())
}
