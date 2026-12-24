//! rings over io_uring and kqueue, with the files, sockets and timers of one worker

use std::{error, fmt, io, net};

pub mod datagram;
pub mod file;
pub mod limit;
pub mod queue;
pub mod random;
pub mod socket;
pub mod timer;
pub mod wake;

pub extern crate native;

/// why a host and port did not resolve
#[derive(Debug)]
pub enum Parse {
    Resolve(io::Error),
    Empty,
}

impl fmt::Display for Parse {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Resolve(cause) => cause.fmt(f),
            Self::Empty => f.write_str("the name has no address"),
        }
    }
}

impl error::Error for Parse {}

impl Parse {
    pub fn resolve(host: (&str, u16)) -> Result<net::SocketAddr, Self> {
        use std::net::ToSocketAddrs as _;
        let mut found = host.to_socket_addrs().map_err(Self::Resolve)?;
        found.next().ok_or(Self::Empty)
    }
}

/// the source of an error: nothing was done, try again later
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Away;

impl fmt::Display for Away {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("not available now")
    }
}

impl error::Error for Away {}

/// the source of an error: it may have been done, no answer came
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Unsure;

impl fmt::Display for Unsure {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("it may have been done")
    }
}

impl error::Error for Unsure {}

/// what a service takes and what it gives
pub trait Io {
    type Input<'a>;
    type Output<'a>;
}

/// one output for each input
pub trait Service {
    type Io: Io;

    fn serve<'a>(&'a mut self, input: <Self::Io as Io>::Input<'a>) -> <Self::Io as Io>::Output<'a>;
}
