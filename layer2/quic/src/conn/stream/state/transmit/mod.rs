pub(in crate::conn) mod log;
pub(in crate::conn) mod peer;
pub(in crate::conn) mod queue;
mod state;

pub(in crate::conn) use state::State;
pub(in crate::conn) mod emit;

const FRAME_HEADER: u8 = 0x3f;
const FRAME_WHOLE: u8 = 0x40;
const FRAME_FIN: u8 = 0x80;
