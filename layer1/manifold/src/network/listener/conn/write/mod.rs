use crate::network::conn::Cause;
use crate::network::conn::setup::Native;
use crate::network::{conn::slot::types, listener::writer::memory::WRITE_BUF_CAP, wire};
use dope_core::driver::route::Identity;

pub mod body;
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

#[derive(Clone, Copy)]
#[repr(u8)]
pub enum End {
    Open,
    Shutdown,
    Close,
}

impl From<()> for End {
    fn from(_: ()) -> Self {
        Self::Open
    }
}

impl End {
    pub(in crate::network::listener) fn apply<'d, ID: Identity, W: wire::Spec>(
        self,
        source: &mut types::Control<'_, 'd, ID, W, impl Native<'d>>,
    ) {
        match self {
            Self::Open => {}
            Self::Shutdown => source.shutdown(),
            Self::Close => source.close_after(Cause::Handler),
        }
    }
}
