use dope_core::driver::receive::Target;
use std::{cell::Cell, convert::Infallible, option, rc::Rc};

use crate::common::RegistrationError;
use dope_core::driver::{
    receive::credit,
    route::{Identity, indices::SlotIndex, table::conn::Capacity},
};
use dope_manifold::network::{
    conn::pool::{change, recv::storage},
    wire::{
        self,
        domain::Limits,
        failure, open,
        receive::{Chunk, Policy, eof, mode, publish, reserve},
        terminal,
    },
};
use dope_test::harness::signals::Progress as _;
use o3::depot::Bounds;

use crate::common::manifold::client::{
    Report,
    connect::{
        Error,
        open::{Probe, State},
    },
};

pub struct Wire {
    pub(crate) audit: Rc<Report>,
    pub(crate) dropped: Rc<Cell<usize>>,
}
pub struct Wait;
pub struct Receive;
pub struct Runtime {
    pub(crate) limits: Limits,
    pub(crate) recv: usize,
    pub(crate) send: usize,
    pub(crate) audit: Rc<Report>,
    pub(crate) dropped: Rc<Cell<usize>>,
}

impl Drop for Runtime {
    fn drop(&mut self) {
        if self.recv != 0 || self.send != 0 {
            self.audit.faults.record(
                Error::CreditRelease {
                    received: self.recv,
                    sent: self.send,
                }
                .into(),
            );
        }
        self.dropped.set(self.dropped.get() + 1);
    }
}

impl<'d, ID: Identity> reserve::Wait<'d, ID> for Wait {
    type Registration = Infallible;

    fn register(self, _: credit::Pending<'d, ID>) -> Result<Self::Registration, RegistrationError> {
        Err(RegistrationError::Index(Bounds {
            index: SlotIndex::fixed::<1>().index().into(),
            capacity: Capacity::fixed::<1>().bounded(),
        }))
    }
}

impl reserve::Kind<Wire> for Receive {
    type Store<M: storage::Mode> = mode::Enabled;
    type Failure<'w> = terminal::Error<'w, Wire>;
    type Block<'a, 'w, 'd, ID: Identity + 'w, M: storage::Mode>
        = reserve::Waiting<Wait>
    where
        Wire: 'w,
        'd: 'w,
        'w: 'a;
    type Transaction<'a, 'w, 'd, ID: Identity + 'w>
        = Infallible
    where
        Wire: 'w,
        'd: 'w,
        'w: 'a;

    fn reserve<'a, 'w, 'd, ID: Identity + 'w, M: storage::Mode>(
        _: &'a mut wire::Identity,
        _: Option<&'a mut ()>,
        _: &'a mut Runtime,
    ) -> reserve::Outcome<
        Self::Transaction<'a, 'w, 'd, ID>,
        Self::Block<'a, 'w, 'd, ID, M>,
        terminal::Error<'w, Wire>,
    >
    where
        Wire: 'w,
        'd: 'w,
        'w: 'a,
    {
        reserve::Outcome::Blocked(reserve::Waiting(Wait))
    }

    fn resources<'a, 'w, 'd: 'w, ID: Identity + 'w>(
        run: &'a mut Runtime,
    ) -> Option<impl reserve::Resources<'d, ID> + 'a>
    where
        Wire: 'w,
        'w: 'a,
    {
        Some(&mut *run)
    }
}

impl<'d, ID: Identity> reserve::Resources<'d, ID> for &mut Runtime {
    fn wake(self, resource: reserve::Resource) {
        match resource {
            reserve::Resource::Recv => self.recv += 1,
            reserve::Resource::Send => self.send += 1,
        }
    }

    fn cancel(self, target: credit::Id<'d, ID>) {
        let slot = target.slot().index().get();
        let capacity = self.limits.connections().count().get();
        if slot >= capacity {
            self.audit
                .faults
                .record(Error::CreditTarget { slot, capacity }.into());
        }
    }
}

impl Policy<Wire> for Receive {
    type Batch<'input> = option::IntoIter<&'input [u8]>;
    type Cursor<'w, 'd>
        = crate::common::Shared<'d>
    where
        'd: 'w;
    type Native<'w, 'd>
        = Chunk<'w, 'd, Wire, crate::common::Open, mode::Disabled>
    where
        'd: 'w;
    type Eof = eof::Clean;
    type Reserve = Self;
    type Credit = mode::Disabled;
    type Discard = mode::Disabled;
    type Publication = publish::Decoded;

    fn process<'a, 'input, 'w, 'd, ID: Identity + 'w>(
        txn: Infallible,
        _: &'input mut [u8],
        _: terminal::Both<'_, 'd, terminal::Error<'w, Wire>, impl Target<'d>>,
    ) -> Self::Batch<'input>
    where
        'd: 'w,
        'w: 'a + 'input,
    {
        match txn {}
    }

    fn read_lease<'a, 'w, 'd, ID: Identity + 'w>(
        txn: Infallible,
        _: crate::common::Received<'d>,
        _: terminal::Both<'_, 'd, terminal::Error<'w, Wire>, impl Target<'d>>,
    ) -> Option<Self::Native<'w, 'd>>
    where
        'd: 'w,
        'w: 'a,
    {
        match txn {}
    }
}

impl<'w, 'd: 'w, ID: Identity + 'w> open::Runtime<'w, 'd, Wire, ID> for Runtime {
    fn try_open(&mut self) -> Result<Option<(wire::Identity, ())>, open::Error<'w, Wire>> {
        Ok(Some((wire::Identity, ())))
    }
}

impl wire::Spec for Wire {
    type Connection<'d, ID: Identity + 'd> = wire::Identity;
    type Storage<ID: Identity> = ();
    type Binding<'d, ID: Identity + 'd> = Self;
    type Runtime<'w, 'd, ID: Identity + 'w>
        = Runtime
    where
        Self: 'w,
        'd: 'w;
    type SendStorage<'d> = ();
    type OpenFailure = failure::Never;
    type TerminalFailure = failure::Never;

    type Bootstrap = Self;
    type Receive = Receive;
}

impl<'w, 'd: 'w, ID: Identity + 'w> change::Prepare<'w, 'd, ID, Wire> for Wire {
    fn try_runtime(self, limits: Limits) -> Result<Runtime, dope_net::Resource> {
        Ok(Runtime {
            limits,
            recv: 0,
            send: 0,
            audit: self.audit,
            dropped: self.dropped,
        })
    }
}

#[derive(Default)]
pub struct Parked {
    live: Cell<bool>,
}

impl State for Parked {
    type Wire = Wire;

    fn connected(app: &Probe<'_, Self>) {
        let live = app.state.live.replace(true);
        if live {
            app.audit.faults.record(Error::Connected(live).into());
        }
    }

    fn prepared(app: &Probe<'_, Self>) {
        let live = app.state.live.get();
        if !live {
            app.audit.faults.record(Error::Preparation(live).into());
        }
    }

    fn cleared(app: &Probe<'_, Self>) {
        let live = app.state.live.replace(false);
        if !live {
            app.audit.faults.record(Error::Closing(live).into());
        }
        app.gate.hit();
    }

    fn retired(app: &Probe<'_, Self>) {
        let live = app.state.live.get();
        let closed = app.gate.hits();
        if live || closed != 1 {
            app.audit
                .faults
                .record(Error::Retired { live, closed }.into());
        }
    }
}
