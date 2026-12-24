use crate::play;

/// what a test may ask of the whole played kernel, and how it may be broken
#[derive(Clone, Copy)]
pub struct Kernel<'n>(pub &'n play::Net);

impl Kernel<'_> {
    /// pages of all groups that lie there, free for the next receives
    pub fn pages(self) -> u32 {
        use crate::play::table::Table;
        let state = self.0.0.borrow();
        state.tables.values().map(Table::free).map(u32::from).sum()
    }

    /// completions that wait for the next enter
    pub fn told(self) -> usize {
        self.0.0.borrow().ready.len()
    }

    /// says from now on that a peer has taken all, whatever is still held
    pub fn lie(self) {
        self.0.0.borrow_mut().order.lies = true;
    }
}
