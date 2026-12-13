use std::num::TryFromIntError;

use dope_dns::{TargetError, lookup::create};
use dope_test::{harness::peer, turn};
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
    Fiber(turn::Run),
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
