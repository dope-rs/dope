pub mod invalid;
mod lane;
mod lookup;
mod name;
mod seek;
mod servers;
mod target;
pub mod wire;

pub use lane::Lane;
pub use lookup::Lookup;
pub use name::Name;
pub use seek::Seek;
pub use servers::Servers;
pub use target::Target;

use dope::wake;
use dope_manifold::desk;
use dope_sys::{kernel, socket::addr};
use std::{error, fmt, time};

/// most connections to name servers per worker
pub const LANES: u32 = 8;

/// receives the results of a `Seek`; the host that holds the `Lookup` desk
pub trait Hear<'d, I = ()>: desk::Lend<'d, Lookup<Self::Path>, I> {
    type Path;
    type Key: Copy;

    fn hear(&mut self, key: Self::Key, news: News<'_, 'd>);
}

/// a result of a lookup
#[derive(Clone, Copy)]
pub enum News<'a, 'd> {
    Found {
        peers: &'a [addr::Internet],
        /// wakes the lookup before its time
        hint: Option<wake::Wake<'d>>,
        /// addresses that did not fit in `peers`
        over: u16,
        ttl: time::Duration,
        /// duration of the lookup
        took: time::Duration,
    },
    /// the lookup failed, the last answer still holds
    Stale(Fault),
    /// no address is left
    Gone(Fault),
}

/// why a lookup failed
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Fault {
    Absent,
    Empty,
    Code(u8),
    Wire(wire::Flaw),
    Native(kernel::Error),
    Closed,
    Late,
}

impl Fault {
    pub fn is_final(self) -> bool {
        matches!(self, Self::Absent | Self::Empty)
    }
}

impl fmt::Display for Fault {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Absent => f.write_str("there is no such name"),
            Self::Empty => f.write_str("the name has no address"),
            Self::Code(code) => write!(f, "the name server answers with code {code}"),
            Self::Wire(flaw) => write!(f, "the answer of the name server is broken: {flaw}"),
            Self::Native(cause) => write!(f, "the name server cannot be reached: {cause}"),
            Self::Closed => f.write_str("the name server closed the connection"),
            Self::Late => f.write_str("the name server does not answer"),
        }
    }
}

impl error::Error for Fault {}

impl From<wire::Flaw> for Fault {
    fn from(flaw: wire::Flaw) -> Self {
        Self::Wire(flaw)
    }
}

impl From<desk::Miss> for Fault {
    fn from(miss: desk::Miss) -> Self {
        match miss {
            desk::Miss::Refused(code) => Self::Native(code),
            desk::Miss::Long | desk::Miss::Lost | desk::Miss::Full => Self::Closed,
        }
    }
}
