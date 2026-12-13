pub(crate) use state::State;

mod guard;
pub mod input;
pub mod read;
pub mod ready;
pub mod retry;
mod state;
pub mod watch;

pub(crate) const CAPACITY: usize = 64;
const LANES: u8 = 3;
