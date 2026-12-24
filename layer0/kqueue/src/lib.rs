//! macOS readiness and file operations for the ring backed by kqueue

mod host;
mod poll;
mod sealed;
mod stage;
mod watch;
mod watchdog;

use dope_sys::ring::soft;

pub use host::Host;
pub use poll::Poll;
pub use watch::Watch;
pub use watchdog::Watchdog;

pub type Engine = soft::Engine<Poll>;
