use crate::keep::{self, lines};
use dope::{timer, wake};

/// an open work of a [`Table`](keep::Table)
pub struct Member<'a, T> {
    pub own: &'a mut T,
    pub(super) lines: &'a mut lines::Lines,
    pub(super) spot: lines::Spot,
}

impl<T> Member<'_, T> {
    pub const fn row(&self) -> u32 {
        self.spot.row()
    }

    pub const fn wake<'d>(&self, io: wake::Wake<'d>) -> wake::Wake<'d> {
        io.part(self.spot.part)
    }

    /// queues it for [`ready`](keep::Table::ready)
    pub fn call(&mut self) {
        self.lines.call(self.spot);
    }

    pub fn set(&mut self, due: timer::Due) {
        self.lines.set(self.spot, due);
    }

    /// moves it to the end of the order of [`first`](keep::Table::first)
    pub fn touch(&mut self) {
        self.lines.touch(self.spot);
    }

    pub fn close<'d, H>(self, host: &mut H)
    where
        T: keep::Keep<'d, H>,
    {
        self.own.quit(host);
        self.lines.close(self.spot);
    }
}
