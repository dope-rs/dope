use crate::io;
use dope::timer;

/// what to wait for, and until when
#[derive(Clone, Copy, Debug)]
#[must_use]
pub struct Pause {
    pub step: io::Step,
    pub due: timer::Due,
}

impl Pause {
    pub fn answer<'d, I: io::Io<'d>>(self, io: I) -> io::Answer<I> {
        io.say(self.step).by(self.due)
    }
}
