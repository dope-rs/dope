use dope::{timer, wake};

/// shared by all turns of a pass
pub struct Shared<'d> {
    pub(crate) now: timer::Tick,
    pub(crate) bell: &'d wake::Bell,
    pub(crate) bells: wake::Rows,
}

impl<'d> Shared<'d> {
    pub(crate) fn wake(&self, row: u32) -> wake::Wake<'d> {
        self.bell.wake(self.bells.at(row))
    }
}
