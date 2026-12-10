use std::mem;

use crate::network::conn::egress::{self, reserve::error};
use dope_core::driver::route::Identity;
use dope_net::link::egress::Rejection;

use crate::client::conn;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Plan {
    Lanes {
        actual: usize,
        minimum: usize,
        maximum: usize,
    },
    Entries {
        actual: u32,
        minimum: u32,
    },
}

/// A proved payload retained with its rejected connection generation.
#[must_use]
pub enum Unsent<'d, B, ID: Identity> {
    Unknown {
        connection: conn::Id<'d, ID>,
        load: egress::NonEmpty<B>,
    },
    Inactive {
        connection: conn::Id<'d, ID>,
        load: egress::NonEmpty<B>,
    },
    Capacity {
        connection: conn::Id<'d, ID>,
        failure: error::Capacity<B>,
    },
}

/// Failure to bind one physical transport generation to a source lane.
#[derive(Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
#[derive(Debug)]
pub enum Open {
    Unknown,
    Occupied,
    Exhausted,
}

/// Failure to order write-half shutdown for one exact connection generation.
#[derive(Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum Shutdown {
    Unknown,
    Inactive,
}

const _: () = {
    assert!(mem::size_of::<Open>() == 1);
    assert!(mem::size_of::<Result<(), Open>>() == 1);
    assert!(mem::size_of::<Shutdown>() == 1);
    assert!(mem::size_of::<Result<(), Shutdown>>() == 1);
};

#[derive(Debug)]
pub enum Write {
    Unknown,
    Inactive,
    Rejected(Rejection),
}

impl From<Rejection> for Write {
    fn from(cause: Rejection) -> Self {
        Self::Rejected(cause)
    }
}
