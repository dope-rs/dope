use crate::resource;
use dope_manifold::conn;
use dope_sys::{kernel, ring};
use o3::store::layout;
use std::{error, fmt};

/// why a service failed
#[derive(Debug)]
pub enum Error<E> {
    Judged(resource::Faults),
    Open(E),
    Native(kernel::Error),
    Memory(layout::Starved),
    Ring(ring::Refuse),
    Few(resource::Few),
    Mount(conn::Miss),
    Lease,
    Stopped,
}

impl<E: fmt::Display> fmt::Display for Error<E> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Judged(faults) => faults.fmt(f),
            Self::Open(cause) => cause.fmt(f),
            Self::Native(cause) => write!(f, "cannot start the worker: {cause}"),
            Self::Memory(_) => f.write_str("no memory for the worker"),
            Self::Ring(cause) => write!(f, "cannot open the ring of the worker: {cause}"),
            Self::Few(cause) => cause.fmt(f),
            Self::Mount(cause) => write!(f, "cannot place the connections: {cause}"),
            Self::Lease => f.write_str("a program runs on this thread already"),
            Self::Stopped => f.write_str("the program was told to stop"),
        }
    }
}

impl<E: error::Error> error::Error for Error<E> {
    fn source(&self) -> Option<&(dyn error::Error + 'static)> {
        match self {
            Self::Open(cause) => cause.source(),
            _ => None,
        }
    }
}
