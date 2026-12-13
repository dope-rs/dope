use crate::common::{Reported, native};
use dope::core::{
    driver::{result::SubmitError, settings::errors},
    executor::session,
    io::socket::install,
};
use dope::manifold::{
    self,
    app::creation,
    network::{conn::egress::Failure, listener::conn::write::body},
};
use dope::net;
use dope_test::{harness::peer, reclaim, turn};
use o3::{
    alloc,
    buffer::{hold, resident, storage, write::consume::scope},
    mem::credit,
};
use std::convert::Infallible;

#[derive(Debug)]
pub enum Wait {
    Held,
    Shutdown(u32),
    Pressure,
    WriteShutdown,
    Closed(usize),
}

pub enum Error {
    Startup(String),
    Native(native::Error),
    Config(manifold::ConfigError),
    Claim(errors::Claim),
    Resident(resident::Reuse),
    Charge(credit::Error),
    Buffer(storage::AllocError),
    Bind(install::Error),
    Allocation(alloc::Error),
    Resource(net::Resource),
    Creation(creation::Error),
    Peer(peer::Error),
    Tls(dope_tls::Error),
    Protocol(rustls::Error),
    Retain(hold::Error),
    Cursor(scope::Error),
    Body(Failure),
    Submit(SubmitError),
    Admit(body::Error),
    Drive(turn::Run),
    Wait(Wait, turn::Run),
    Reclaim(reclaim::Error),
    Unexpected(Reported),
    Target(usize),
    Response(usize),
    Send,
    Receive,
    Tag,
    Suffix,
    Staging,
    RecordSplit {
        start: usize,
        end: usize,
        boundary: usize,
    },
    NoSplit,
    Session(session::Error<Infallible>),
    Shutdown(Option<session::Shutdown>),
}

impl From<turn::Run> for Error {
    fn from(error: turn::Run) -> Self {
        Self::Drive(error)
    }
}

impl From<native::Error> for Error {
    fn from(error: native::Error) -> Self {
        Self::Native(error)
    }
}

impl From<peer::Error> for Error {
    fn from(error: peer::Error) -> Self {
        Self::Peer(error)
    }
}
