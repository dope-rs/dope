use dope_sys::ring::soft;

mod poll;
pub mod tcp;

pub use poll::Poll;

/// the engine of macOS over the calls of Linux
pub type Engine = soft::Engine<Poll>;
