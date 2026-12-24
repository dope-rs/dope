use dope::{timer, wake};

/// shared by all turns of a pass
pub struct Pass<'d> {
    pub now: timer::Tick,
    pub bell: &'d wake::Bell,
    pub bells: wake::Rows,
}

impl<'d> Pass<'d> {
    pub(crate) fn wake(&self, row: u32) -> wake::Wake<'d> {
        self.bell.wake(self.bells.at(row))
    }
}
