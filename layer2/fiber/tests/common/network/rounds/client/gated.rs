use std::{cell::Cell, option, rc::Rc};

use crate::common::Received;
use dope::core::io::transfer;
use dope::core::io::transfer::Length;
use dope::manifold::network::wire;
use dope::manifold::network::wire::receive::mode::access;
use dope::manifold::network::wire::receive::{eof, mode, publication, reserve};
use dope::manifold::network::wire::send::reclaim;
use dope::manifold::network::wire::terminal::Terminal;
use dope::manifold::network::wire::{failure, open, receive, terminal};
use dope_core::driver::route::Identity;
use dope_test::harness::signals;
use o3::{
    buffer,
    buffer::{
        hold,
        write::{
            consume,
            consume::{Consume, scope},
        },
    },
};

#[derive(Default)]
pub struct Probe {
    pub(crate) released: Cell<usize>,
    pub(crate) established: signals::Gate,
    pub(crate) eof: signals::Gate,
    pub(crate) retained: signals::Gate,
    pub(crate) retired: signals::Gate,
}

pub struct Wire {
    pub(crate) established: bool,
    pub(crate) probe: Rc<Probe>,
}

impl Drop for Wire {
    fn drop(&mut self) {
        self.probe.retired.hit();
    }
}

pub struct Cursor<'d> {
    pub(crate) view: crate::common::Received<'d>,
    pub(crate) probe: Rc<Probe>,
}

impl Drop for Cursor<'_> {
    fn drop(&mut self) {
        self.probe.released.set(self.probe.released.get() + 1);
    }
}

// SAFETY: the default admits the Lease slice; consumption preserves its exact suffix.
unsafe impl<'d> access::Cursor<'d> for Cursor<'d> {}

impl transfer::Length for Cursor<'_> {
    fn len(&self) -> transfer::Len {
        Length::len(&self.view)
    }
}

impl buffer::Residency for Cursor<'_> {
    fn resident(&self) -> usize {
        0
    }
}

// SAFETY: the cursor exposes the same borrowed slice; default retention only copies it.
unsafe impl<'d> hold::raw::Retain<'d> for Cursor<'d> {}

impl AsRef<[u8]> for Cursor<'_> {
    fn as_ref(&self) -> &[u8] {
        self.view.as_ref()
    }
}

// SAFETY: all cursor views expose this same driver's exclusive receive range.
unsafe impl buffer::raw::Consume for Cursor<'_> {
    fn consume<const MAX: u32>(prefix: buffer::raw::Input<&mut Self, scope::Prefix<MAX>>) {
        let (owner, end) = prefix.into_parts();
        // SAFETY: projection preserves the exact admitted owner, range and end.
        <Received<'_> as buffer::raw::Consume>::consume(unsafe {
            buffer::raw::Input::from_parts(&mut owner.view, end)
        });
    }
}

impl consume::Consume for Cursor<'_> {
    fn remaining(&self) -> usize {
        Consume::remaining(&self.view)
    }

    fn try_consume(&mut self, amount: usize) -> Result<(), consume::Error> {
        self.view.try_consume(amount)
    }

    fn consume_max(&mut self, max: usize) -> usize {
        self.view.consume_max(max)
    }
}

pub struct Recv;

impl receive::Policy<Wire> for Recv {
    type Batch<'a>
        = option::IntoIter<&'a [u8]>
    where
        Self: 'a;
    type Cursor<'w, 'd>
        = Cursor<'d>
    where
        'd: 'w;
    type Native<'w, 'd>
        = receive::Chunk<'w, 'd, Wire, mode::Disabled>
    where
        'd: 'w;
    type Eof = eof::State;
    type Reserve = reserve::Borrowed;
    type Credit = mode::Enabled;
    type Discard = mode::Disabled;
    type Publication = publication::Decoded;

    fn process<'a, 'input, 'w, 'd, ID: Identity + 'w>(
        txn: <Self::Reserve as reserve::Kind<Wire>>::Transaction<'a, 'w, 'd, ID>,
        bytes: &'input mut [u8],
        end: terminal::Both<'_, 'd, terminal::Error<'w, Wire>>,
    ) -> Self::Batch<'input>
    where
        Wire: 'w,
        'd: 'w,
        'w: 'a + 'input,
    {
        let wire = txn.into_wire();
        let output = if !wire.established {
            wire.established = true;
            wire.probe.established.hit();
            None.into_iter()
        } else {
            Some(&*bytes).into_iter()
        };
        {
            drop(end);
            output
        }
    }

    fn read_lease<'a, 'w, 'd, ID: Identity + 'w>(
        txn: <Self::Reserve as reserve::Kind<Wire>>::Transaction<'a, 'w, 'd, ID>,
        bytes: crate::common::Received<'d>,
        end: terminal::Both<'_, 'd, terminal::Error<'w, Wire>>,
    ) -> Option<Self::Native<'w, 'd>>
    where
        Wire: 'w,
        'd: 'w,
        'w: 'a,
    {
        let wire = txn.into_wire();
        if !wire.established {
            wire.established = true;
            wire.probe.established.hit();
            return {
                drop(end);
                None
            };
        }
        let held = Cursor {
            view: bytes,
            probe: Rc::clone(&wire.probe),
        };
        wire.probe.retained.hit();
        {
            drop(end);
            Some(receive::Chunk::from_raw(held))
        }
    }
}

impl eof::Eof<Wire> for Recv {
    fn eof<'w, 'd: 'w, ID: Identity + 'w>(
        wire: &mut Wire,
        end: terminal::Send<'_, 'd, terminal::Error<'w, Wire>>,
    ) where
        Wire: 'w,
    {
        wire.probe.eof.hit();
        end.terminal(Terminal::Clean)
    }
}

impl wire::Spec for Wire {
    type Connection<'d, ID: Identity + 'd> = Self;
    type Storage<ID: Identity> = ();
    type Binding<'d, ID: Identity + 'd> = Rc<Probe>;
    type Runtime<'w, 'd, ID: Identity + 'w>
        = Rc<Probe>
    where
        Self: 'w,
        'd: 'w;
    type SendStorage<'d> = ();
    type OpenFailure = failure::Never;
    type TerminalFailure = failure::Never;

    type Bootstrap = Self;
    type Receive = Recv;
    type Reclaim = reclaim::OnComplete;
}

impl<'w, 'd: 'w, ID: Identity + 'w> open::Runtime<'w, 'd, Wire, ID> for Rc<Probe> {
    fn try_open(&mut self) -> Result<Option<(Wire, ())>, open::Error<'w, Wire>> {
        let wire = Wire {
            established: false,
            probe: Rc::clone(self),
        };
        Ok(Some((wire, ())))
    }
}
