use crate::network::connection::duplex;
use crate::network::wire;
use crate::network::wire::receive;

mod io;
pub(crate) mod recv;
pub mod transmit;
pub mod types;

pub use io::Io;

pub(crate) type Engine<'d, W> = duplex::Duplex<
    'd,
    <<W as wire::Spec>::Receive as receive::Policy<W>>::Discard,
>;

pub(in crate::network::connection) enum Control {
    Eof,
    Cancelled,
    Failed(dope_core::Errno),
    NoChunk { needs_rearm: bool },
}
