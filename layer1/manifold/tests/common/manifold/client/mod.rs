use crate::common::contract::codec::errors::Truncated;
use crate::common::manifold::client::switch::decode;
use dope_core::Errno;
use dope_core::driver::{
    settings,
    settings::{claim::Needs, errors},
};
use dope_manifold::timing;
use dope_manifold::{
    client::{attempt, open},
    network::conn::egress::reserve::exact,
};
use dope_net::link::egress;
use dope_test::harness::observe::{self, Trace};
use std::cell::{self, Cell};

pub mod backoff;
pub mod kind;
pub mod probe;
pub mod send;
pub mod side;
pub mod switch;

pub trait Configure: settings::Resource {
    fn configured(&self) -> Result<settings::Config, errors::Claim>;
}
impl<T: settings::Resource> Configure for T {
    fn configured(&self) -> Result<settings::Config, errors::Claim> {
        Needs::from_tree(self)
            .and_then(|needs| needs.apply_to(settings::Config::for_profile::<timing::Balanced>()))
    }
}

pub mod connect;
pub mod finish;

/// Exact failures and terminal send counts observed from one application.
pub struct Report {
    pub(crate) faults: Trace<Error, 16>,
    pub(crate) sent: Cell<Option<usize>>,
    pub(crate) cancelled: Cell<Option<usize>>,
}

impl Default for Report {
    fn default() -> Self {
        Self {
            faults: Trace::default(),
            sent: Cell::new(Some(0)),
            cancelled: Cell::new(Some(0)),
        }
    }
}

impl Report {
    pub fn values(&self) -> Result<(cell::Ref<'_, [Error]>, [Option<usize>; 2]), observe::Error> {
        let faults = self.faults.values()?;
        Ok((faults, [self.sent.get(), self.cancelled.get()]))
    }

    pub fn record_sent(&self) {
        self.sent
            .set(self.sent.get().and_then(|count| count.checked_add(1)));
    }

    pub fn cancelled(&self) {
        self.cancelled
            .set(self.cancelled.get().and_then(|count| count.checked_add(1)));
    }
}

#[derive(Debug)]
pub enum Error {
    Connect(attempt::ConnectFault),
    Exhaust(open::Exhaustion),
    Open(open::Exhaustion),
    Receive(Errno),
    Truncated(Truncated),
    Enqueue(egress::Rejection),
    Admit(exact::Failure),
    Decode(decode::Error),
    Send(send::Error),
    Finish(finish::Error),
    Probe(probe::Error),
    Connection(connect::Error),
    Switch(switch::Error),
    Kind(kind::Error),
    Side(side::Error),
}

impl From<connect::Error> for Error {
    fn from(cause: connect::Error) -> Self {
        Self::Connection(cause)
    }
}
