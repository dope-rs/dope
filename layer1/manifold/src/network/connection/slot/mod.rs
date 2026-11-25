use dope_core::driver::receive::credit::error::Arm;

use crate::network::connection::duplex;
use crate::network::wire;
use crate::network::wire::{receive, send};

mod io;
pub(crate) mod recv;
pub mod transmit;
pub mod types;

pub use io::Io;

pub(crate) type Engine<'d, ID, W> = duplex::Duplex<
    'd,
    ID,
    <<W as wire::Spec>::Receive as receive::Policy<W>>::Discard,
    <<W as wire::Spec>::Send as send::Policy<W>>::Reclaim,
>;

pub(in crate::network::connection) enum Control {
    Eof,
    Cancelled,
    Failed(dope_core::Errno),
    Credit { cause: Arm, needs_rearm: bool },
    NoChunk { needs_rearm: bool },
}
