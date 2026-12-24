use crate::{io, keep};
use dope::{timer, wake};
use std::ops;

/// round robin: the last stream served, and the one being served
pub(crate) struct Walk {
    pub(crate) last: u32,
    pub(super) given: Option<u32>,
}

pub(crate) struct Marks<C: ?Sized> {
    pub(crate) ready: u128,
    pub(super) late: u128,
    pub(super) held: u128,
    pub(crate) walk: Walk,
    pub(super) dues: crate::Sweep<C>,
}

pub struct Live<'a, 'd, P: io::Protocol<'d>> {
    pub(super) message: &'a mut keep::Message,
    pub(super) own: &'a mut P::Work,
    pub(super) marks: &'a mut Marks<[timer::Due]>,
    pub(super) at: u32,
    pub(super) part: u32,
}

impl Walk {
    /// starts before stream 0
    pub(super) const fn new(count: usize) -> Self {
        Self {
            last: count as u32 - 1,
            given: None,
        }
    }
}

impl<const N: usize> Marks<[timer::Due; N]> {
    pub(super) const BLANK: Self = Self {
        ready: 0,
        late: 0,
        held: 0,
        walk: Walk::new(N),
        dues: crate::Sweep::new([timer::Due::NONE; N]),
    };
}

impl<'d, P: io::Protocol<'d>> Live<'_, 'd, P> {
    pub const fn is_late(&self) -> bool {
        self.marks.late & 1 << self.at != 0
    }

    pub const fn call(&mut self) {
        self.marks.ready |= 1 << self.at;
    }

    pub fn work(&mut self) -> &mut P::Work {
        self.marks.held |= 1 << self.at;
        self.message.far.work(self.own)
    }

    pub fn lost(
        &mut self,
        inner: &mut P,
        hold: &mut P::Hold,
        host: &mut P::Host,
    ) -> ops::ControlFlow<()> {
        self.marks.held |= 1 << self.at;
        self.message.lost(self.own, inner, (hold, host))
    }

    pub fn bell(&self, wake: wake::Wake<'d>) -> wake::Wake<'d> {
        wake.part(self.part)
    }

    pub fn wait<A: io::Pace>(mut self, step: io::Step, until: timer::Due, now: timer::Tick) {
        self.stand::<A>(step, until, true, now);
    }

    fn stand<A: io::Pace>(
        &mut self,
        step: io::Step,
        until: timer::Due,
        moved: bool,
        now: timer::Tick,
    ) {
        use crate::keep::deadline;
        self.message.turned::<A>(now, step, moved);
        let due = until.or(deadline::<A>(step, self.message.read, now));
        self.marks.dues.set(self.at as usize, due);
    }

    pub fn turn<'w, A: io::Pace, O: io::Out<'w, P::Load>>(
        mut self,
        inner: &mut P,
        hold: &mut P::Hold,
        host: &mut P::Host,
        io: &mut io::Io<'w, 'd, O>,
    ) -> Result<keep::Said, io::Cause<P::Error>> {
        let bit = 1u128 << self.at;
        self.marks.held |= bit;
        if self.marks.late & bit != 0 && self.message.late(self.own, inner).is_break() {
            self.marks.late &= !bit;
            self.marks.ready &= !bit;
            return Err(crate::io::Cause::Late);
        }
        io.seen.part += self.part;
        let said = self.message.run(self.own, inner, (hold, host), io);
        io.seen.part -= self.part;
        let said = said.map_err(crate::io::Cause::Protocol)?;
        self.keep::<A>(&said, io.seen.now);
        Ok(said)
    }

    pub(super) fn keep<A: io::Pace>(
        &mut self,
        keep::Said { pause, moved }: &keep::Said,
        now: timer::Tick,
    ) {
        let bit = 1u128 << self.at;
        let marks = &mut *self.marks;
        if marks.walk.given == Some(self.at) {
            marks.walk.given = None;
        }
        marks.late &= !bit;
        if matches!(
            pause.step,
            io::Step::Room | io::Step::Stuck | io::Step::Spent
        ) {
            marks.ready |= bit;
        } else {
            marks.ready &= !bit;
        }
        self.stand::<A>(pause.step, pause.due, *moved, now);
    }
}
