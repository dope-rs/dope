use std::{cell::Cell, option};

use crate::common::{Received, network::Cursor};
use dope::core::io::transfer;
use dope::core::io::transfer::Length;
use dope::manifold::network::wire;
use dope::manifold::network::wire::receive::{eof, mode, publish};
use dope::manifold::network::wire::terminal::Terminal;
use dope::manifold::network::wire::{failure, open, receive, terminal};
use dope_core::driver::{receive::Target, route::Identity};
use dope_test::harness::signals::LocalGate;
use o3::buffer::storage::provided;

#[derive(Default)]
pub struct Probe {
    pub(crate) released: Cell<usize>,
    pub(crate) established: LocalGate,
    pub(crate) eof: LocalGate,
    pub(crate) retained: LocalGate,
    pub(crate) retired: LocalGate,
}

pub struct Conn<'w> {
    established: bool,
    probe: &'w Probe,
}

impl<'w> Conn<'w> {
    fn receive(&mut self) -> Option<&'w Probe> {
        if self.established {
            return Some(self.probe);
        }
        self.established = true;
        self.probe.established.handle().hit();
        None
    }
}

impl Drop for Conn<'_> {
    fn drop(&mut self) {
        self.probe.retired.handle().hit();
    }
}

pub struct Release<'w>(&'w Cell<usize>);

impl Drop for Release<'_> {
    fn drop(&mut self) {
        self.0.set(self.0.get() + 1);
    }
}

impl<'w, 'd: 'w> receive::Source<'w, 'd> for Cursor<Received<'d>, Release<'w>> {
    type Billed<A: provided::raw::Bill + 'w> = Cursor<Received<'d, A>, Release<'w>, A>;

    fn bill<A: provided::raw::Bill + 'w, G>(self, guard: G) -> (Self::Billed<A>, G) {
        (Cursor::new(self.view.bill(), self.guard), guard)
    }
}

impl<A: provided::raw::Bill> transfer::Length for Cursor<Received<'_, A>, Release<'_>, A> {
    fn len(&self) -> transfer::Len {
        Length::len(&self.view)
    }
}

pub struct Wire;

impl receive::Policy<Wire> for Wire {
    type Batch<'a> = option::IntoIter<&'a [u8]>;
    type Cursor<'w, 'd>
        = Cursor<Received<'d>, Release<'w>>
    where
        'd: 'w;
    type Native<'w, 'd>
        = receive::Chunk<'w, 'd, Wire, provided::raw::Open, mode::Disabled>
    where
        'd: 'w;
    type Eof = eof::State;
    type Reserve = ();
    type Credit = mode::Enabled;
    type Discard = mode::Disabled;
    type Publication = publish::Decoded;

    fn process<'a, 'input, 'w, 'd, ID: Identity + 'w>(
        wire: &'a mut Conn<'w>,
        bytes: &'input mut [u8],
        _: terminal::Both<'_, 'd, terminal::Error<'w, Wire>, impl Target<'d>>,
    ) -> Self::Batch<'input>
    where
        Wire: 'w,
        'd: 'w,
        'w: 'a + 'input,
    {
        wire.receive().and(Some(&*bytes)).into_iter()
    }

    fn read_lease<'a, 'w, 'd, ID: Identity + 'w>(
        wire: &'a mut Conn<'w>,
        bytes: Received<'d>,
        _: terminal::Both<'_, 'd, terminal::Error<'w, Wire>, impl Target<'d>>,
    ) -> Option<Self::Native<'w, 'd>>
    where
        Wire: 'w,
        'd: 'w,
        'w: 'a,
    {
        let probe = wire.receive()?;
        let held = Cursor::new(bytes, Release(&probe.released));
        probe.retained.handle().hit();
        Some(receive::Chunk::from_raw(held))
    }
}

impl eof::Eof<Wire> for Wire {
    fn eof<'w, 'd: 'w, ID: Identity + 'w>(
        wire: &mut Conn<'w>,
        end: terminal::Send<'_, 'd, terminal::Error<'w, Wire>, impl Target<'d>>,
    ) where
        Wire: 'w,
    {
        wire.probe.eof.handle().hit();
        end.terminal(Terminal::Clean)
    }
}

impl wire::Spec for Wire {
    type Connection<'d, ID: Identity + 'd> = Conn<'d>;
    type Storage<ID: Identity> = ();
    type Binding<'d, ID: Identity + 'd> = &'d Probe;
    type Runtime<'w, 'd, ID: Identity + 'w>
        = &'w Probe
    where
        'd: 'w;
    type SendStorage<'d> = ();
    type OpenFailure = failure::Never;
    type TerminalFailure = failure::Never;

    type Bootstrap = Self;
    type Receive = Self;
}

impl<'w, 'd: 'w, ID: Identity + 'w> open::Runtime<'w, 'd, Wire, ID> for &'w Probe {
    fn try_open(&mut self) -> Result<Option<(Conn<'w>, ())>, open::Error<'w, Wire>> {
        let wire = Conn {
            established: false,
            probe: self,
        };
        Ok(Some((wire, ())))
    }
}
