use crate::play;
use dope::{timer, wake};
use dope_manifold::io;
use std::marker;

/// a wire lent for one turn
pub struct Lent<'t, 'd, L>(&'t mut play::Wire<'d>, marker::PhantomData<L>);

impl<'t, 'd, L> Lent<'t, 'd, L> {
    pub(super) const fn new(wire: &'t mut play::Wire<'d>) -> Self {
        Self(wire, marker::PhantomData)
    }
}

impl<'t, 'd, L: AsRef<[u8]> + Clone> io::Io<'d> for Lent<'t, 'd, L> {
    type Peer = ();
    type Brand = io::Here<'t>;
    type Load = L;
    type Room<'r>
        = io::Space<'r, Self::Brand>
    where
        Self: 'r;

    fn now(&self) -> timer::Tick {
        self.0.now
    }

    fn landed(&self) -> timer::Tick {
        self.0.landed
    }

    fn wake(&self) -> wake::Wake<'d> {
        self.0.wake
    }

    fn is_ended(&self) -> bool {
        self.0.input.ended
    }

    fn taken(&self) -> u32 {
        self.0.input.taken
    }

    fn spend(&mut self) -> Result<(), io::Stall<Self::Brand>> {
        use dope_manifold::io::Why;
        let left = self.0.units.checked_sub(1);
        self.0.units = left.ok_or(io::Stall::new(Why::Spent))?;
        Ok(())
    }

    fn parts(&mut self, (): ()) -> (io::Input<'_>, io::Space<'_, Self::Brand>) {
        let play::Wire { input, output, .. } = &mut *self.0;
        let rest = &mut input.bytes[input.taken as usize..];
        let most = if output.fin {
            output.end as usize
        } else {
            output.bytes.len()
        };
        let room = &mut output.bytes[..most];
        (
            io::Input::new(rest, &mut input.taken),
            io::Space::new(room, &mut output.end),
        )
    }

    fn fin(&mut self) {
        self.0.output.fin = true;
    }
}
