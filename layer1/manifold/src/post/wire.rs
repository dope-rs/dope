use crate::io;
use dope::wake;

/// what a courier gets for one turn: datagrams have neither rows nor an end
pub struct Wire<'d, M> {
    pub pass: io::Pass<'d>,
    pub units: io::Units,
    pub out: M,
}

impl<'d, M> Wire<'d, M> {
    /// the bell of its socket
    pub fn wake(&self) -> wake::Wake<'d> {
        self.pass.wake(0)
    }
}
