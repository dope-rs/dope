use crate::{io, keep};
use dope::{timer, wake};
use o3::data::bytes;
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

/// the wire of a stream, which rings a bell of its own
pub(super) struct Link<I> {
    pub(super) io: I,
    pub(super) bell: u32,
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

    pub fn wait<A: io::Pace>(mut self, step: crate::io::Step, until: timer::Due, now: timer::Tick) {
        self.stand::<A>(step, until, true, now);
    }

    fn stand<A: io::Pace>(
        &mut self,
        step: crate::io::Step,
        until: timer::Due,
        moved: bool,
        now: timer::Tick,
    ) {
        use crate::keep::deadline;
        self.message.turned::<A>(now, step, moved);
        let due = until.or(deadline::<A>(step, self.message.read, now));
        self.marks.dues.set(self.at as usize, due);
    }

    pub fn turn<A: io::Pace, I: io::Io<'d, Peer = (), Load = P::Load>>(
        mut self,
        inner: &mut P,
        hold: &mut P::Hold,
        host: &mut P::Host,
        io: I,
    ) -> Result<io::Said<I::Brand>, io::Cause<P::Error>> {
        let bit = 1u128 << self.at;
        let now = io.now();
        self.marks.held |= bit;
        if self.marks.late & bit != 0 && self.message.late(self.own, inner).is_break() {
            self.marks.late &= !bit;
            self.marks.ready &= !bit;
            return Err(crate::io::Cause::Late);
        }
        let bell = self.part;
        let said = self
            .message
            .run(self.own, inner, (hold, host), &mut Link { io, bell })
            .map_err(crate::io::Cause::Protocol)?;
        self.keep::<A, _>(&said, now);
        Ok(said)
    }

    pub(super) fn keep<A: io::Pace, B>(&mut self, said: &io::Said<B>, now: timer::Tick) {
        let bit = 1u128 << self.at;
        let marks = &mut *self.marks;
        if marks.walk.given == Some(self.at) {
            marks.walk.given = None;
        }
        marks.late &= !bit;
        if matches!(said.step(), crate::io::Step::Again(_)) {
            marks.ready |= bit;
        } else {
            marks.ready &= !bit;
        }
        self.stand::<A>(said.step(), said.due(), said.is_moved(), now);
    }
}

impl<'d, I: io::Io<'d, Peer = ()>> io::Io<'d> for Link<I> {
    const GONE: bool = I::GONE;

    type Peer = ();
    type Brand = I::Brand;
    type Load = I::Load;
    type Room<'r>
        = I::Room<'r>
    where
        Self: 'r;

    fn now(&self) -> timer::Tick {
        self.io.now()
    }

    fn landed(&self) -> timer::Tick {
        self.io.landed()
    }

    fn wake(&self) -> wake::Wake<'d> {
        self.io.wake().part(self.bell)
    }

    fn is_ended(&self) -> bool {
        self.io.is_ended()
    }

    fn taken(&self) -> u32 {
        self.io.taken()
    }

    fn spend(&mut self) -> Result<(), io::Stall<I::Brand>> {
        self.io.spend()
    }

    fn parts(&mut self, (): ()) -> (io::Input<'_>, I::Room<'_>) {
        self.io.parts(())
    }

    fn fin(&mut self) {
        self.io.fin();
    }

    fn came(&mut self, (): ()) -> io::Input<'_> {
        self.io.came(())
    }

    fn pour(&mut self, (): (), bytes: &[u8]) -> Result<usize, io::Stall<I::Brand>> {
        self.io.pour((), bytes)
    }

    fn carry(
        &mut self,
        (): (),
        rest: &mut bytes::Rest<I::Load>,
    ) -> Result<(), io::Stall<I::Brand>> {
        self.io.carry((), rest)
    }

    fn echo(&mut self, (): (), count: usize) -> Result<usize, io::Stall<I::Brand>> {
        self.io.echo((), count)
    }

    fn frame<const HEAD: usize>(
        &mut self,
        (): (),
        rest: &mut bytes::Rest<I::Load>,
        most: usize,
    ) -> Result<(&mut [u8; HEAD], usize), io::Stall<I::Brand>> {
        self.io.frame((), rest, most)
    }
}
