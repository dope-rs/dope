use crate::play;
use dope::{timer, wake};
use dope_manifold::io;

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
    left: io::Units,
    pass: io::Pass<'d>,
}

const fn pass(now: timer::Tick, wake: wake::Wake<'_>) -> io::Pass<'_> {
    use dope_manifold::conn::Ranks;
    io::Pass {
        now,
        bell: wake.bell,
        bells: wake.at.rows(0),
        purse: Ranks::NONE,
    }
}

impl<'d> Wire<'d> {
    /// input and output buffers of `size` bytes
    pub fn new(wake: wake::Wake<'d>, size: u32) -> Self {
        use crate::Clock;
        let now = Clock::tick(0);
        Self {
            input: Input::new(size as usize),
            output: Output::new(size as usize),
            units: 1,
            wake,
            now,
            landed: now,
            left: io::Units::new(1),
            pass: pass(now, wake),
        }
    }

    /// lends the wire for one turn
    pub fn lend(&mut self) -> play::Lent<'_, 'd> {
        self.left = io::Units::new(self.units);
        self.pass = pass(self.now, self.wake);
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
