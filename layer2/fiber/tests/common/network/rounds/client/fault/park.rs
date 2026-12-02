use std::cell::Cell;

use dope::core::driver::receive::credit;
use dope::core::driver::route::Identity;
use dope::core::driver::route::table::conn::Capacity;
use dope::core::io::recv;
use dope::manifold::network::wire;
use dope::manifold::network::wire::receive::{eof, mode, reserve};
use dope::manifold::network::wire::{failure, open, receive, send, terminal};
use dope_test::harness::signals::LocalGate;
use o3::depot::queue::tagged::entry;
use reserve::Completion as _;

pub struct Wire;
pub struct Receive;
pub enum Never {}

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

impl reserve::Completion for Transaction<'_, '_> {
    fn complete(self) {
        self.0.received = true;
        self.0.state.received.handle().hit();
    }
}

impl reserve::Registration for Never {
    fn commit(self) {
        match self {}
    }
}

impl<'d, ID: Identity> reserve::Wait<'d, ID, Wire> for Wait<'_> {
    type Registration = Never;

    fn register(self, _: credit::Pending<'d, ID>) -> Result<Never, entry::Error<Capacity>> {
        self.0.rejected.handle().hit();
        Err(entry::Error::Index {
            index: 1,
            capacity: Capacity::fixed::<1>(),
        })
    }
}

impl reserve::Try<Wire> for Receive {
    type Block<'a, 'w, 'd, ID: Identity + 'w>
        = Wait<'w>
    where
        'd: 'w,
        'w: 'a;
    type Transaction<'a, 'w, 'd, ID: Identity + 'w>
        = Transaction<'a, 'w>
    where
        'd: 'w,
        'w: 'a;

    fn try_reserve<'a, 'w, 'd, ID: Identity + 'w>(
        wire: &'a mut Conn<'w>,
        _: Option<&'a mut ()>,
        _: &'a mut &'w State,
    ) -> reserve::Outcome<Transaction<'a, 'w>, Wait<'w>, terminal::Error<'w, Wire>>
    where
        'd: 'w,
        'w: 'a,
    {
        if wire.received {
            reserve::Outcome::Blocked(Wait(wire.state))
        } else {
            reserve::Outcome::Ready(Transaction(wire))
        }
    }

    fn cancel<'w, 'd, ID: Identity + 'w>(run: &mut &'w State, target: credit::Id<'d, ID>)
    where
        'd: 'w,
    {
        run.cancelled.set(Some(target.slot().index().get()));
    }

    fn release_recv<'w, 'd, ID: Identity + 'w>(run: &mut &'w State)
    where
        'd: 'w,
    {
        run.released.handle().hit();
    }

    fn release_send<'w, 'd, ID: Identity + 'w>(run: &mut &'w State)
    where
        'd: 'w,
    {
        run.released.handle().hit();
    }
}

impl receive::Policy<Wire> for Receive {
    type Batch<'a> = std::option::IntoIter<&'a [u8]>;
    type Cursor<'w, 'd>
        = recv::Shared<'d>
    where
        'd: 'w;
    type Native<'w, 'd>
        = receive::Chunk<'w, 'd, Wire, mode::Disabled>
    where
        'd: 'w;
    type Eof = eof::Clean;
    type Reserve = reserve::Waiting<Self>;
    type Credit = mode::Disabled;
    type Discard = mode::Disabled;
    type Publication = receive::publication::Raw;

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
        bytes: recv::Lease<'d>,
        end: terminal::Both<'_, 'd, terminal::Error<'w, Wire>>,
    ) -> Option<Self::Native<'w, 'd>>
    where
        'd: 'w,
        'w: 'a,
    {
        txn.complete();
        let output = Some(bytes.into_shared());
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
    type Reclaim = send::reclaim::OnComplete;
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
