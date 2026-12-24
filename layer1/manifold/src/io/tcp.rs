use crate::io;
use dope::{queue, timer, wake};
use o3::data::bytes;

pub(crate) enum Fin {
    Open,
    Asked,
    Sent(queue::Flight<queue::Shut>),
    Done,
}

impl Fin {
    pub(crate) fn send<'d, F: queue::Field>(
        &mut self,
        slot: queue::Slot<'d>,
        row: u32,
        slots: queue::Slots<'_, 'd, queue::One>,
    ) {
        if matches!(self, Self::Asked) {
            *self = Self::Sent(slots.ask::<queue::Shut, F>(slot, row).0);
        }
    }

    pub(crate) fn take(&mut self) -> Option<queue::Flight<queue::Shut>> {
        use std::mem::replace;
        match replace(self, Self::Open) {
            Self::Sent(flight) => Some(flight),
            _ => None,
        }
    }

    pub(crate) fn land(&mut self) {
        if !matches!(self, Self::Sent(_)) {
            use dope_sys::kernel::raw::Native;
            Native::invalid(format_args!("early shutdown"))
        }
        *self = Self::Done;
    }
}

/// what earlier turns left, and where this one writes
pub(crate) trait Past {
    fn at(&self) -> u32;
    /// when its input landed, if in an earlier pass
    fn landed(&self) -> Option<timer::Tick>;
    fn is_ended(&self) -> bool;
    fn is_busy(&self) -> bool;
    fn fin(&mut self) -> &mut Fin;
    /// with the length written before this turn
    fn out(&mut self) -> (queue::Space<'_>, u32);
}

/// nothing is left: the connection was at rest
pub(crate) struct Fresh<'w, 'd, F, L> {
    pub(crate) fin: Fin,
    pub(crate) berth: queue::Berth<'w, 'd, F, L>,
}

pub(crate) struct Held<'a> {
    pub(crate) at: u32,
    pub(crate) landed: Option<timer::Tick>,
    pub(crate) ended: bool,
    pub(crate) busy: bool,
    pub(crate) from: u32,
    pub(crate) fin: &'a mut Fin,
    pub(crate) out: queue::Space<'a>,
}

pub(crate) struct Tcp<'a, 'd, L, B> {
    pub(crate) past: B,
    pub(crate) input: &'a mut [u8],
    pub(crate) taken: u32,
    pub(crate) units: u32,
    pub(crate) row: u32,
    pub(crate) shared: &'a io::Shared<'d>,
    pub(crate) load: Option<bytes::Rest<L>>,
}

impl<'a, 'd, L, B> Tcp<'a, 'd, L, B> {
    pub(crate) const fn new<A: io::Pace>(
        past: B,
        input: &'a mut [u8],
        (shared, row): (&'a io::Shared<'d>, u32),
    ) -> Self {
        Self {
            past,
            input,
            taken: 0,
            units: A::UNITS,
            row,
            shared,
            load: None,
        }
    }
}

impl<F: queue::Size, L> Past for Fresh<'_, '_, F, L> {
    fn at(&self) -> u32 {
        0
    }

    fn landed(&self) -> Option<timer::Tick> {
        None
    }

    fn is_ended(&self) -> bool {
        false
    }

    fn is_busy(&self) -> bool {
        false
    }

    fn fin(&mut self) -> &mut Fin {
        &mut self.fin
    }

    fn out(&mut self) -> (queue::Space<'_>, u32) {
        (self.berth.space(), 0)
    }
}

impl Past for Held<'_> {
    fn at(&self) -> u32 {
        self.at
    }

    fn landed(&self) -> Option<timer::Tick> {
        self.landed
    }

    fn is_ended(&self) -> bool {
        self.ended
    }

    fn is_busy(&self) -> bool {
        self.busy
    }

    fn fin(&mut self) -> &mut Fin {
        self.fin
    }

    fn out(&mut self) -> (queue::Space<'_>, u32) {
        (self.out.lend(), self.from)
    }
}

impl<'a, 'd, L: AsRef<[u8]> + Clone, B: Past> io::Io<'d> for Tcp<'a, 'd, L, B> {
    type Peer = ();
    type Brand = io::Here<'a>;
    type Load = L;
    type Room<'r>
        = io::Space<'r, Self::Brand>
    where
        Self: 'r;

    fn now(&self) -> timer::Tick {
        self.shared.now
    }

    fn landed(&self) -> timer::Tick {
        self.past.landed().unwrap_or(self.shared.now)
    }

    fn wake(&self) -> wake::Wake<'d> {
        self.shared.wake(self.row)
    }

    fn is_ended(&self) -> bool {
        self.past.is_ended()
    }

    fn taken(&self) -> u32 {
        self.taken
    }

    fn spend(&mut self) -> Result<(), io::Stall<Self::Brand>> {
        self.units = self
            .units
            .checked_sub(1)
            .ok_or(io::Stall::new(io::Why::Spent))?;
        Ok(())
    }

    #[inline]
    fn came(&mut self, (): ()) -> io::Input<'_> {
        let mut input = io::Input::new(&mut self.input[self.taken as usize..], &mut self.taken);
        input.from += self.past.at();
        input
    }

    #[inline]
    fn parts(&mut self, (): ()) -> (io::Input<'_>, io::Space<'_, Self::Brand>) {
        let mut input = io::Input::new(&mut self.input[self.taken as usize..], &mut self.taken);
        input.from += self.past.at();
        let is_open = matches!(self.past.fin(), Fin::Open);
        let is_busy = self.past.is_busy();
        let (out, from) = self.past.out();
        let space = if !is_open {
            io::Space::over(out.most(0), from, Some(io::Why::Never))
        } else if self.load.is_some() {
            io::Space::over(out.most(0), from, Some(io::Why::Room))
        } else {
            io::Space::over(out, from, is_busy.then_some(io::Why::Room))
        };
        (input, space)
    }

    fn carry(&mut self, (): (), rest: &mut bytes::Rest<L>) -> Result<(), io::Stall<Self::Brand>> {
        let left = rest.as_ref().len();
        if left == 0 {
            return Ok(());
        }
        if !matches!(self.past.fin(), Fin::Open) {
            return Err(io::Stall::new(io::Why::Never));
        }
        if self.past.is_busy() || self.load.is_some() {
            return Err(io::Stall::new(io::Why::Room));
        }
        self.load = Some(rest.clone());
        rest.take(left);
        Ok(())
    }

    fn fin(&mut self) {
        let fin = self.past.fin();
        if matches!(fin, Fin::Open) {
            *fin = Fin::Asked;
        }
    }
}
