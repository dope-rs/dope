use crate::io;
use dope::{timer, wake};
use std::marker;

/// a wire without a peer, for work that goes on after the connection
pub struct Gone<'d, L> {
    now: timer::Tick,
    wake: wake::Wake<'d>,
    start: u32,
    end: u32,
    load: marker::PhantomData<L>,
}

impl<'d, L> Gone<'d, L> {
    pub const fn new(now: timer::Tick, wake: wake::Wake<'d>) -> Self {
        Self {
            now,
            wake,
            start: 0,
            end: 0,
            load: marker::PhantomData,
        }
    }
}

impl<'d, L: AsRef<[u8]> + Clone> io::Io<'d> for Gone<'d, L> {
    const GONE: bool = true;

    type Peer = ();
    type Brand = io::Apart;
    type Load = L;
    type Room<'r>
        = io::Space<'r, Self::Brand>
    where
        Self: 'r;

    fn now(&self) -> timer::Tick {
        self.now
    }

    fn landed(&self) -> timer::Tick {
        self.now
    }

    fn wake(&self) -> wake::Wake<'d> {
        self.wake
    }

    fn is_ended(&self) -> bool {
        true
    }

    fn taken(&self) -> u32 {
        self.start
    }

    fn spend(&mut self) -> Result<(), io::Stall<io::Apart>> {
        Err(io::Stall::new(io::Why::Never))
    }

    fn parts(&mut self, (): ()) -> (io::Input<'_>, io::Space<'_, io::Apart>) {
        use dope::queue::Space;
        let input = io::Input::new(&mut [], &mut self.start);
        (
            input,
            io::Space::over(Space::new(&mut [], &mut self.end), 0, Some(io::Why::Never)),
        )
    }

    fn fin(&mut self) {}
}
