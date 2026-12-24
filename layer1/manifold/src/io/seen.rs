use crate::{conn, io};
use dope::{timer, wake};

/// what a turn is told; a layer changes what it knows better
#[derive(Clone, Copy)]
pub struct Seen<'w, 'd> {
    pub now: timer::Tick,
    /// when the last input byte landed, if in an earlier pass
    pub landed: Option<timer::Tick>,
    /// the peer sends no more
    pub ended: bool,
    /// the bell of a stream within its row
    pub part: u32,
    pub row: u32,
    pub pass: &'w io::Pass<'d>,
}

impl<'d> Seen<'_, 'd> {
    pub fn wake(&self) -> wake::Wake<'d> {
        self.pass.wake(self.row).part(self.part)
    }

    pub(crate) const fn owner(&self) -> conn::Owner<'d> {
        self.pass.owner(self.row)
    }

    /// room for `size` bytes that the peer has not paid for; `None` says so at once
    pub fn lend(&self, size: u32) -> Option<conn::Loan> {
        self.pass.purse.lend(self.row, size, self.now)
    }

    /// so many bytes are still to come, as the peer has said
    #[inline]
    pub fn tell(&self, left: u64) {
        use dope::queue::Bound;
        // the first window holds them, else
        if left > Bound::FIRST.get().into() {
            self.owner().tell(left);
        }
    }
}

/// the first row, of which nothing more is known
impl<'w, 'd> From<&'w io::Pass<'d>> for Seen<'w, 'd> {
    fn from(pass: &'w io::Pass<'d>) -> Self {
        Self {
            now: pass.now,
            landed: None,
            ended: false,
            part: 0,
            row: 0,
            pass,
        }
    }
}
