use std::slice;

use dope_core::{driver::route::Identity, io::transfer};
use dope_manifold::network::wire;
use dope_manifold::network::wire::{failure, open, receive, send, terminal};
use o3::base::{marker::ThreadBound, num::bounded};
use receive::mode::Disabled;
use send::reclaim::OnSubmit;

pub struct Wire;

/// Each native submission borrows exactly one byte; the next byte remains owned.
pub struct Segments {
    bytes: [u8; 2],
    consumed: bounded::U32<0, 2>,
    _thread: ThreadBound,
}

impl send::Store for Segments {
    fn as_slice(&self) -> &[u8] {
        self.bytes
            .get(self.consumed.into_usize())
            .map_or(&[], slice::from_ref)
    }

    fn release(_: o3::mem::slot::Occupied<'_, Self>) -> send::Availability {
        send::Availability::Unchanged
    }
}

impl send::Consume for Segments {
    fn consume_max(&mut self, max: transfer::Len) {
        self.consumed = bounded::U32::clamp(self.consumed.into_usize() + max.into_raw());
    }
}

impl send::Policy<Wire> for Wire {
    type Reclaim = OnSubmit;

    fn send<'input, 'a, 'w: 'a, 'd: 'w + 'input, ID: Identity + 'w, I: send::Source<'input>>(
        ready: send::Ready<'a, 'w, 'd, ID, Wire>,
        plain: I,
        _: terminal::Send<'_, 'd, terminal::Error<'w, Wire>>,
    ) -> send::Handoff<Self::Reclaim>
    where
        Wire: 'w,
    {
        ready.submit_transformed::<_, false>(send::progress::Input::new(plain))
    }

    fn after_send<'a, 'w: 'a, 'd: 'w, ID: Identity + 'w>(
        mut ready: send::Ready<'a, 'w, 'd, ID, Wire>,
        sent: send::Sent,
        _: terminal::Send<'_, 'd, terminal::Error<'w, Wire>>,
    ) -> (send::Progress, send::Availability)
    where
        Wire: 'w,
    {
        ready.completed(sent);
        (
            ready.submit_buffered::<false>(),
            send::Availability::Unchanged,
        )
    }

    fn settle<'a, 'w: 'a, 'd: 'w, ID: Identity + 'w>(
        mut ready: send::Ready<'a, 'w, 'd, ID, Wire>,
        sent: send::Sent,
        _: Option<terminal::Drain<'_, 'w, Wire>>,
    ) -> (send::Progress, send::Availability)
    where
        Wire: 'w,
    {
        ready.completed(sent);
        let progress = if ready.is_discarded() {
            send::Progress::Discarded
        } else {
            ready.submit_buffered::<true>()
        };
        (progress, send::Availability::Unchanged)
    }

    fn flush<'a, 'w: 'a, 'd: 'w, ID: Identity + 'w>(
        ready: send::Ready<'a, 'w, 'd, ID, Wire>,
        _: terminal::Send<'_, 'd, terminal::Error<'w, Wire>>,
    ) -> send::Progress
    where
        Wire: 'w,
    {
        ready.submit_buffered::<false>()
    }

    fn drain<'a, 'w: 'a, 'd: 'w, ID: Identity + 'w>(
        ready: send::Ready<'a, 'w, 'd, ID, Wire>,
        _: Option<terminal::Drain<'_, 'w, Wire>>,
    ) -> send::Progress
    where
        Wire: 'w,
    {
        ready.submit_buffered::<true>()
    }

    fn close<'a, 'w: 'a, 'd: 'w, ID: Identity + 'w>(
        ready: send::Seal<'a, 'w, 'd, ID, Wire>,
        _: terminal::Send<'_, 'd, terminal::Error<'w, Wire>>,
    ) -> send::Progress
    where
        Wire: 'w,
    {
        ready.idle::<false>()
    }
}

impl wire::Spec for Wire {
    type Connection<'d, ID: Identity + 'd> = Self;
    type Storage<ID: Identity> = ();
    type Binding<'d, ID: Identity + 'd> = ();
    type Runtime<'w, 'd, ID: Identity + 'w>
        = Self
    where
        'd: 'w;
    type SendStorage<'d> = Segments;
    type OpenFailure = failure::Never;
    type TerminalFailure = failure::Never;
    type Bootstrap = Self;
    type Receive = receive::Transparent<Disabled>;
    type Send = Self;
}

impl<'w, 'd: 'w, ID: Identity + 'w> open::Runtime<'w, 'd, Wire, ID> for Wire {
    fn try_open(&mut self) -> Result<Option<(Wire, Segments)>, open::Error<'w, Wire>> {
        Ok(Some((Wire, Segments {
            bytes: *b"12",
            consumed: bounded::U32::exact::<0>(),
            _thread: ThreadBound::NEW,
        })))
    }
}
