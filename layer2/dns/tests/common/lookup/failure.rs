use std::{net::SocketAddr, num::TryFromIntError};

use dope::{core::executor::session, manifold::app::creation};
use dope_dns::{
    TargetError,
    lookup::{
        create,
        error::{self, Error},
    },
};
use dope_test::{fibers, harness::peer};
use o3::alloc;

#[derive(Debug)]
pub enum Run {
    Repeated,
    Allocated(usize),
    TargetClone,
    LaneAdmission,
    Exhausted(alloc::Exhausted),
    Target(TargetError),
    Create(create::Error),
    Fiber(fibers::Run),
}

#[derive(Debug)]
pub enum App {
    Install(creation::Error),
    Session(session::Error<Result<Result<Option<SocketAddr>, Error<error::Completion<1>>>, Run>>),
    Run(Run),
}

#[derive(Debug)]
pub enum Server {
    Cookie,
    Header,
    Label { offset: usize, value: u8 },
    Name,
    Stream,
    Size { actual: usize, expected: usize },
    Kind { actual: u16, expected: u16 },
    Pointer,
    Offset(usize),
    Length(TryFromIntError),
    Io(peer::Error),
}
