use crate::io;
use dope::timer;

/// how a turn ends: what to wait for, and until when
#[derive(Clone, Copy, Debug)]
#[must_use]
pub struct Pause {
    pub step: io::Step,
    pub due: timer::Due,
}

impl From<io::Step> for Pause {
    fn from(step: io::Step) -> Self {
        step.by(timer::Due::NONE)
    }
}
