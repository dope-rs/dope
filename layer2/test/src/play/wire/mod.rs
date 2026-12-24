use crate::play;
use dope::{timer, wake};

mod input;
pub(super) mod lent;
mod output;

pub(super) use input::Input;
pub(super) use output::Output;

/// an in-memory connection for a protocol
pub struct Wire<'d> {
    /// input from the peer
    pub input: Input,
    /// output to the peer
    pub output: Output,
    /// messages one turn may start
    pub units: u32,
    pub wake: wake::Wake<'d>,
    pub now: timer::Tick,
    /// when the last input arrived
    landed: timer::Tick,
}

impl<'d> Wire<'d> {
    /// input and output buffers of `size` bytes
    pub fn new(wake: wake::Wake<'d>, size: u32) -> Self {
        use crate::Clock;
        Self {
            input: Input::new(size as usize),
            output: Output::new(size as usize),
            units: 1,
            wake,
            now: Clock::tick(0),
            landed: Clock::tick(0),
        }
    }

    /// lends the wire for one turn
    pub fn lend<L>(&mut self) -> play::Lent<'_, 'd, L> {
        play::Lent::new(self)
    }

    /// takes all output
    pub fn send(&mut self) -> Vec<u8> {
        self.output.send(usize::MAX)
    }

    /// adds input, which must fit
    pub fn land(&mut self, bytes: &[u8]) {
        self.input.land(bytes);
        self.landed = self.now;
    }
}
