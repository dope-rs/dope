use dope::manifold::network::conn::pool::recv::storage;
use std::{cell::Cell, convert::Infallible, option};

use dope::core::driver::receive::credit;
use dope::core::driver::route::Identity;
use dope::core::driver::route::table::conn::Capacity;
use dope::manifold::network::wire;
use dope::manifold::network::wire::receive::{eof, mode, publish, reserve};
use dope::manifold::network::wire::send::reclaim;
use dope::manifold::network::wire::{failure, open, receive, terminal};
use dope_test::harness::signals::LocalGate;
use o3::depot::queue::tagged::entry;

pub struct Wire;
pub struct Receive;

#[derive(Default)]
pub struct State {
    pub received: LocalGate,
    pub rejected: LocalGate,
    pub released: LocalGate,
    pub cancelled: Cell<Option<u32>>,
}

pub struct Conn<'a> {
    state: &'a State,
    received: bool,
}

pub struct Transaction<'a, 'w>(&'a mut Conn<'w>);
pub struct Wait<'a>(&'a State);

impl Transaction<'_, '_> {
    fn complete(self) {
        self.0.received = true;
        self.0.state.received.handle().hit();
    }
}

impl<'d, ID: Identity> reserve::Wait<'d, ID> for Wait<'_> {
    type Registration = Infallible;

    fn register(
        self,
        _: credit::Pending<'d, ID>,
    ) -> Result<Self::Registration, entry::Error<Capacity>> {
        self.0.rejected.handle().hit();
        Err(entry::Error::Index {
            index: 1,
            capacity: Capacity::fixed::<1>(),
        })
    }
}

impl reserve::Kind<Wire> for Receive {
    type Store<M: storage::raw::Mode> = mode::Enabled;
    type Failure<'w> = terminal::Error<'w, Wire>;
    type Block<'a, 'w, 'd, ID: Identity + 'w, M: storage::raw::Mode>
        = reserve::Waiting<Wait<'w>>
    where
        'd: 'w,
        'w: 'a;
    type Transaction<'a, 'w, 'd, ID: Identity + 'w>
        = Transaction<'a, 'w>
    where
        'd: 'w,
        'w: 'a;

    fn reserve<'a, 'w, 'd, ID: Identity + 'w, M: storage::raw::Mode>(
        wire: &'a mut Conn<'w>,
        _: Option<&'a mut ()>,
        _: &'a mut &'w State,
    ) -> reserve::Outcome<Transaction<'a, 'w>, reserve::Waiting<Wait<'w>>, terminal::Error<'w, Wire>>
    where
        'd: 'w,
        'w: 'a,
    {
        if wire.received {
            reserve::Outcome::Blocked(reserve::Waiting(Wait(wire.state)))
        } else {
            reserve::Outcome::Ready(Transaction(wire))
        }
    }

    fn resources<'a, 'w, 'd: 'w, ID: Identity + 'w>(
        run: &'a mut &'w State,
    ) -> Option<impl reserve::Resources<'d, ID> + 'a>
    where
        Wire: 'w,
        'w: 'a,
    {
        Some(*run)
    }
}

impl<'d, ID: Identity> reserve::Resources<'d, ID> for &State {
    fn wake(self, _: reserve::Resource) {
        self.released.handle().hit();
    }

    fn cancel(self, target: credit::Id<'d, ID>) {
        self.cancelled.set(Some(target.slot().index().get()));
    }
}

impl receive::Policy<Wire> for Receive {
    type Batch<'a> = option::IntoIter<&'a [u8]>;
    type Cursor<'w, 'd>
        = crate::common::Retained<'d>
    where
        'd: 'w;
    type Native<'w, 'd>
        = receive::Chunk<'w, 'd, Wire, mode::Disabled>
    where
        'd: 'w;
    type Eof = eof::Clean;
    type Reserve = Self;
    type Credit = mode::Disabled;
    type Discard = mode::Disabled;
    type Publication = publish::Raw;

    fn process<'a, 'input, 'w, 'd, ID: Identity + 'w>(
        txn: Transaction<'a, 'w>,
        bytes: &'input mut [u8],
        end: terminal::Both<'_, 'd, terminal::Error<'w, Wire>>,
    ) -> Self::Batch<'input>
    where
        'd: 'w,
        'w: 'a + 'input,
    {
        txn.complete();
        let output = Some(&*bytes).into_iter();
        drop(end);
        output
    }

    fn read_lease<'a, 'w, 'd, ID: Identity + 'w>(
        txn: Transaction<'a, 'w>,
        bytes: crate::common::Received<'d>,
        end: terminal::Both<'_, 'd, terminal::Error<'w, Wire>>,
    ) -> Option<Self::Native<'w, 'd>>
    where
        'd: 'w,
        'w: 'a,
    {
        txn.complete();
        let output = Some(bytes.into());
        drop(end);
        output.map(receive::Chunk::from_raw)
    }
}

impl wire::Spec for Wire {
    type Connection<'d, ID: Identity + 'd> = Conn<'d>;
    type Storage<ID: Identity> = ();
    type Binding<'d, ID: Identity + 'd> = &'d State;
    type Runtime<'w, 'd, ID: Identity + 'w>
        = &'w State
    where
        'd: 'w;
    type SendStorage<'d> = ();
    type OpenFailure = failure::Never;
    type TerminalFailure = failure::Never;
    type Bootstrap = Self;
    type Receive = Receive;
    type Reclaim = reclaim::OnComplete;
}

impl<'w, 'd: 'w, ID: Identity + 'w> open::Runtime<'w, 'd, Wire, ID> for &'w State {
    fn try_open(&mut self) -> Result<Option<(Conn<'w>, ())>, open::Error<'w, Wire>> {
        let wire = Conn {
            state: *self,
            received: false,
        };
        Ok(Some((wire, ())))
    }
}
