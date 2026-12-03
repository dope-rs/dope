use crate::network::{conn::egress::reserve::error::Full, listener::writer::memory::WRITE_BUF_CAP};

pub mod body;
pub(super) mod direct;
pub mod error;
pub mod raw;

pub const HEADER_CAPACITY: usize = WRITE_BUF_CAP;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub enum Deferred {
    Turn,
    Capacity,
    OrderedDrain,
}

#[derive(Debug)]
pub enum Reject {
    Geometry(Full),
    Header,
}

#[derive(Clone, Copy)]
#[repr(u8)]
pub enum End {
    Open,
    Shutdown,
    Close,
}
