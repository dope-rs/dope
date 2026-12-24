use crate::conn;
use dope::{timer, wake};

/// shared by all turns of a pass
pub struct Pass<'d> {
    pub now: timer::Tick,
    pub bell: &'d wake::Bell,
    pub bells: wake::Rows,
    /// what strangers may still fill
    pub purse: conn::Ranks<'d>,
}

impl<'d> Pass<'d> {
    pub(crate) const fn owner(&self, row: u32) -> conn::Owner<'d> {
        self.purse.owner(row, self.now)
    }

    pub(crate) fn wake(&self, row: u32) -> wake::Wake<'d> {
        self.bell.wake(self.bells.at(row))
    }
}
