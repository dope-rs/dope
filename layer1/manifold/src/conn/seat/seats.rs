use crate::{
    conn::{goes, life, seat},
    io, keep,
};
use dope::queue;
use dope_sys::ring;
use o3::proof::outcome;
use std::mem;

/// shared by all rows of a kind
pub trait Seats<'d, P: io::Protocol<'d>>: Sized {
    const EAGER: bool = false;
    /// receive buffers shared by all rows
    const LIMIT: usize = usize::MAX;
    type Field: queue::Field;
    type Wire;
    /// what a message keeps of its wire between turns
    type Own: Default;
    type Lane: AsMut<seat::Tally>;
    type Wave;

    fn once(&mut self) {}
    fn handed(&mut self, _: &queue::Handed<'_, 'd>) {}
    fn is_ready(&self) -> bool {
        true
    }
    /// room for one more answer; submits the ring if there is none
    fn ready<K: ring::raw::Kernel>(
        &mut self,
        _: &mut queue::Ring<'d, K>,
    ) -> Result<(), outcome::Dry> {
        Ok(())
    }
    fn is_told(&self) -> bool {
        true
    }
    /// asks whether the kernel has taken every entry
    fn check<K: ring::raw::Kernel>(&mut self, _: &queue::Ring<'d, K>) {}
    /// ends the turns of a pass; returned buffers may be used again
    fn publish(&mut self) {}
    /// windows that lie with the kernel, or will at the end of the pass
    fn laid(&self) -> u32 {
        0
    }
    /// so many may
    fn lays(&mut self, _: u32) {}
    /// receives for a row that stood in the line, if it still wants to
    fn ask(
        &mut self,
        at: (u32, queue::Slot<'d>),
        wire: &mut Self::Wire,
        kept: usize,
        slots: queue::Slots<'_, 'd, queue::One>,
    );
    fn make(&mut self, row: u32) -> Self::Wire;
    fn parts(&mut self) -> (&mut Self::Lane, &mut Self::Wave);
}

/// free seats; `next` is the one used last
pub(crate) struct Spare<'d, P: io::Protocol<'d>, S: seat::Seats<'d, P>> {
    pub(crate) next: seat::Bare<'d, P, S>,
    pub(crate) free: Vec<seat::Bare<'d, P, S>>,
    /// rows that end as soon as what is under way has come back
    pub(crate) leaves: u32,
}

impl<'d, P: io::Protocol<'d>, S: seat::Seats<'d, P>> Spare<'d, P, S> {
    pub(crate) fn new(rows: usize, host: &mut P::Host) -> Self {
        Self {
            next: Self::make(host),
            free: Vec::with_capacity(rows),
            leaves: 0,
        }
    }

    #[inline(never)]
    fn make(host: &mut P::Host) -> seat::Bare<'d, P, S> {
        use crate::keep::{Kept, Setup};
        use o3::store::slot::Lodge;
        Lodge::new(P::Work::make(host, &mut Setup::new()))
    }

    pub(crate) fn take(&mut self, host: &mut P::Host) -> seat::Bare<'d, P, S> {
        let next = match self.free.pop() {
            Some(seat) => seat,
            None => Self::make(host),
        };
        mem::replace(&mut self.next, next)
    }

    /// a seat for a new message
    pub(crate) fn begin(&mut self, host: &mut P::Host) -> seat::Taken<'d, P, S> {
        self.take(host).write(keep::Far::default().into())
    }

    /// the seat of a row's message, or a new one; `Some(true)`: the row was at rest
    pub(crate) fn sit(
        &mut self,
        phase: &mut life::Phase<seat::Taken<'d, P, S>>,
        begun: keep::Far,
        host: &mut P::Host,
    ) -> (Option<bool>, seat::Taken<'d, P, S>) {
        match mem::replace(phase, life::Phase::Idle) {
            life::Phase::Held(seat) => (None, seat),
            _ => (Some(true), self.take(host).write(begun.into())),
        }
    }

    /// ends the message and frees its seat
    pub(crate) fn rise(&mut self, seat: seat::Taken<'d, P, S>, host: &mut P::Host) {
        let (guest, mut bare) = seat.take();
        guest.message.far.over(&mut bare.keep, host);
        self.free.push(mem::replace(&mut self.next, bare));
    }
}

/// free rows, files and seats
pub(crate) struct Stock<'d, P: io::Protocol<'d>, S: seat::Seats<'d, P>> {
    pub(crate) free: Vec<u32>,
    pub(crate) most: u32,
    pub(crate) files: queue::Files<'d>,
    pub(crate) spare: seat::Spare<'d, P, S>,
    pub(crate) goes: goes::Goes,
    /// if there are fewer seats than rows
    pub(crate) house: Option<Box<life::House>>,
}
