use crate::{ask, sealed::gate};
use dope::{queue, timer, wake};
use dope_manifold::{io, keep};

pub(crate) mod lent;

pub struct Turn<'t> {
    now: timer::Tick,
    due: timer::Due,
    pub(crate) wake: wake::Wake<'t>,
    pub(crate) key: &'t mut gate::Key,
    pub(crate) asks: ask::Reach<'t>,
    pub io: crate::Lent<'t>,
}

impl<'t> Turn<'t> {
    #[inline(always)]
    pub fn new<'d: 't, W: ask::Places>(
        (now, wake): (timer::Tick, wake::Wake<'d>),
        io: crate::Lent<'t>,
        gate: &'t mut gate::Gate<'d>,
        (table, places): (&'t ask::Table<W>, &'t mut W),
        used: &'t mut keep::Use,
    ) -> Self {
        Self {
            now,
            due: timer::Due::NONE,
            wake,
            key: &mut gate.key,
            asks: ask::Reach::new(table, places, used),
            io,
        }
    }

    pub fn space<T>(write: impl FnOnce(&mut queue::Space<'_>) -> T) -> Option<T> {
        use crate::sealed::held::Held;
        let mut held = Held::take()?;
        let value = write(&mut held.get_mut().io.space);
        held.back();
        Some(value)
    }

    pub(crate) fn keep(&mut self) {
        self.asks.keep();
    }

    pub const fn now(&self) -> timer::Tick {
        self.now
    }

    pub fn after(&self, span: timer::Span) -> timer::Due {
        match span {
            timer::Span::ZERO => timer::Due::PAST,
            _ => self.now.max(timer::Tick::now()).after(span),
        }
    }

    pub const fn wake(&self) -> wake::Wake<'t> {
        self.wake
    }

    pub fn by(&mut self, at: timer::Due) {
        self.due = self.due.min(at);
    }

    pub(crate) fn open<'x, 'd, T>(
        &'x mut self,
        item: &'x gate::Shared<'d, T>,
    ) -> (&'x mut T, wake::Wake<'d>, &'x mut crate::Lent<'t>) {
        let (item, wake) = item.reach(self.key, self.wake);
        (item, wake, &mut self.io)
    }

    pub fn rest(self) -> io::Pause {
        io::Pause {
            step: self.io.step,
            due: self.due,
        }
    }
}
