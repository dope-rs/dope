use crate::{ask, sealed::gate};
use dope::{queue, timer, wake};
use dope_manifold::{io, keep};
use std::fmt;

pub(crate) mod lent;

pub struct Turn<'t> {
    /// the time, the bell, and the purse of the row that this turn is for
    pub seen: &'t io::Seen<'t, 't>,
    due: timer::Due,
    pub(crate) key: &'t mut gate::Key,
    pub(crate) asks: ask::Reach<'t>,
    pub io: crate::Lent<'t>,
}

impl<'t> Turn<'t> {
    #[inline(always)]
    pub fn new<'d: 't, W: ask::Places>(
        seen: &'t io::Seen<'t, 'd>,
        io: crate::Lent<'t>,
        gate: &'t mut gate::Gate<'d>,
        (table, places): (&'t ask::Table<W>, &'t mut W),
        used: &'t mut keep::Use,
    ) -> Self {
        Self {
            seen,
            due: timer::Due::NONE,
            key: &mut gate.key,
            asks: ask::Reach::new(table, places, used),
            io,
        }
    }

    pub fn space<T>(
        write: impl FnOnce(&mut queue::Space<'_>, &io::Seen<'_, '_>) -> T,
    ) -> Option<T> {
        use crate::sealed::held::Held;
        let mut held = Held::take()?;
        let turn = held.get_mut();
        let value = write(&mut turn.io.space, turn.seen);
        held.back();
        Some(value)
    }

    /// a line for the log of the program, said at the end of this poll
    ///
    /// ```
    /// use dope_fiber::Turn;
    ///
    /// #[dope_fiber::fiber]
    /// async fn check(free: u64) {
    ///     if free < 1 << 30 {
    ///         Turn::warn(format_args!("{free} bytes are left on the disk"));
    ///     }
    /// }
    /// ```
    pub fn warn(line: fmt::Arguments<'_>) {
        use crate::ask::Left;
        Left::Line(line.to_string()).push();
    }

    pub(crate) fn keep(&mut self) {
        self.asks.keep();
    }

    pub const fn now(&self) -> timer::Tick {
        self.seen.now
    }

    pub fn after(&self, span: timer::Span) -> timer::Due {
        match span {
            timer::Span::ZERO => timer::Due::PAST,
            _ => self.now().max(timer::Tick::now()).after(span),
        }
    }

    pub fn wake(&self) -> wake::Wake<'t> {
        self.seen.wake()
    }

    pub fn by(&mut self, at: timer::Due) {
        self.due = self.due.min(at);
    }

    pub(crate) fn open<'x, 'd, T>(
        &'x mut self,
        item: &'x gate::Shared<'d, T>,
    ) -> (&'x mut T, wake::Wake<'d>, &'x mut crate::Lent<'t>) {
        let (item, wake) = item.reach(self.key, self.seen.wake());
        (item, wake, &mut self.io)
    }

    pub fn rest(self) -> io::Pause {
        io::Pause {
            step: self.io.step,
            due: self.due,
        }
    }
}
