use crate::io;
use dope::{timer, wake};

pub struct Within<'a, I, T, const HEAD: usize, const TAIL: usize> {
    pub(super) wire: &'a mut I,
    pub(super) to: T,
    pub(super) frame: &'a mut io::Frame<HEAD, TAIL>,
}

impl<'d, I, T, const HEAD: usize, const TAIL: usize> io::Io<'d> for Within<'_, I, T, HEAD, TAIL>
where
    I: io::Io<'d, Peer = T>,
    T: Copy,
{
    const GONE: bool = I::GONE;

    type Peer = ();
    type Brand = I::Brand;
    type Load = I::Load;
    type Room<'r>
        = io::Space<'r, Self::Brand>
    where
        Self: 'r;

    fn now(&self) -> timer::Tick {
        self.wire.now()
    }

    fn landed(&self) -> timer::Tick {
        self.wire.landed()
    }

    fn wake(&self) -> wake::Wake<'d> {
        self.wire.wake()
    }

    fn is_ended(&self) -> bool {
        self.frame.ended
    }

    fn taken(&self) -> u32 {
        self.frame.start
    }

    fn spend(&mut self) -> Result<(), io::Stall<I::Brand>> {
        self.wire.spend()
    }

    fn parts(&mut self, (): ()) -> (io::Input<'_>, io::Space<'_, I::Brand>) {
        let (input, space) = self.wire.split(self.to);
        let frame = &mut self.frame;
        (
            input.open(&mut frame.start, frame.open),
            space.within(HEAD, &mut frame.end, frame.most),
        )
    }

    fn fin(&mut self) {
        self.frame.fin = true;
    }
}
