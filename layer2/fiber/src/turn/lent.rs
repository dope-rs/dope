use dope::queue;
use dope_manifold::io;

pub struct Lent<'t> {
    pub input: io::Input<'t>,
    pub space: queue::Space<'t>,
    pub ended: bool,
    /// bytes written before this turn
    pub(super) from: u32,
    pub(super) tide: io::Tide,
    pub(super) step: dope_manifold::io::Step,
}

impl<'t> Lent<'t> {
    #[inline(always)]
    pub fn on<'w, 'd, L, O: io::Out<'w, L>>(io: &'t mut io::Io<'w, 'd, O>) -> Self {
        let ended = io.seen.ended;
        let (tide, space) = (io.out.tide(), io.out.space());
        Self {
            input: io.input.lend(),
            from: space.count(),
            space,
            ended,
            tide,
            step: dope_manifold::io::Step::Wait,
        }
    }

    /// without a peer: no input, and nothing goes out
    pub fn alone(end: &'t mut u32) -> Self {
        Self {
            input: io::Input::new(&mut [], 0),
            space: queue::Space::new(&mut [], end),
            ended: true,
            from: 0,
            tide: io::Tide::Shut,
            step: dope_manifold::io::Step::Wait,
        }
    }

    pub fn lend<'l>(&mut self, count: usize, loan: crate::Loan<'l>) -> Option<&'l mut [u8]> {
        use crate::sealed::loan::take;
        take(&mut self.input, count, loan)
    }

    /// what stands in front of the free bytes
    pub const fn tide(&self) -> io::Tide {
        match self.tide {
            io::Tide::Clear if self.space.count() != self.from => io::Tide::Busy,
            tide => tide,
        }
    }

    pub fn read(&mut self) {
        if self.step == dope_manifold::io::Step::Wait {
            self.step = dope_manifold::io::Step::Read;
        }
    }

    pub fn write(&mut self) {
        self.step = dope_manifold::io::Step::Room;
    }

    /// `space` was full: another turn when there is room
    pub const fn full(&mut self) {
        self.step = self.tide().full();
    }
}
