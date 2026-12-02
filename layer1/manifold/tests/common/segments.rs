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
    consumed: bounded::raw::U32<0, 2>,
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
        self.consumed = bounded::raw::U32::clamp(self.consumed.into_usize() + max.into_raw());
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
    type Reclaim = OnSubmit;

    fn after_send<'w, ID: Identity + 'w>(
        _: &mut Self::Connection<'w, ID>,
        store: &mut Self::SendStorage<'w>,
        sent: dope_core::io::transfer::Len,
    ) -> (Result<(), terminal::Error<'w, Self>>, send::Availability)
    where
        Self: 'w,
    {
        send::Consume::consume_max(store, sent);
        (Ok(()), send::Availability::Unchanged)
    }

    fn settle_send<'w, ID: Identity + 'w>(
        _: &mut Self::Connection<'w, ID>,
        store: &mut Self::SendStorage<'w>,
        sent: dope_core::io::transfer::Len,
        _: Option<terminal::Drain<'_, 'w, Self>>,
    ) -> (std::task::Poll<()>, send::Availability)
    where
        Self: 'w,
    {
        send::Consume::consume_max(store, sent);
        (std::task::Poll::Ready(()), send::Availability::Unchanged)
    }
}

impl<'w, 'd: 'w, ID: Identity + 'w> open::Runtime<'w, 'd, Wire, ID> for Wire {
    fn try_open(&mut self) -> Result<Option<(Wire, Segments)>, open::Error<'w, Wire>> {
        Ok(Some((
            Wire,
            Segments {
                bytes: *b"12",
                consumed: bounded::raw::U32::exact::<0>(),
                _thread: ThreadBound::NEW,
            },
        )))
    }
}
