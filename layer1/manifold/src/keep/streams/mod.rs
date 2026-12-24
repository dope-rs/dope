use crate::{
    io,
    keep::{self, live},
};
use dope::timer;
use o3::data::set;
use std::mem;

pub(super) mod opens;
pub(super) mod seat;
pub(super) mod slot;
pub(super) mod turned;
pub(super) mod vacant;

pub struct Streams<'d, P: io::Protocol<'d>, X, const N: usize> {
    slots: [Option<slot::Held<P::Work, X>>; N],
    used: bool,
    open: u128,
    live: u128,
    base: u32,
    pub(crate) marks: live::Marks<[timer::Due; N]>,
}

impl<'d, P: io::Protocol<'d>, X, const N: usize> keep::Kept<'d, P::Host> for Streams<'d, P, X, N>
where
    P::Host: keep::Lent<keep::Slot<P::Work, X>>,
{
    const BITS: u32 = {
        assert!(P::Work::BITS == 0);
        N as u32
    };

    fn reserve(host: &mut P::Host, count: u32) {
        P::Work::reserve(host, 2 * count);
    }

    fn make(_: &mut P::Host, setup: &mut keep::Setup) -> Self {
        const {
            assert!(N > 0 && N <= 128);
        }
        let mut streams = Self {
            base: 0,
            slots: [const { None }; N],
            used: false,
            open: 0,
            live: 0,
            marks: live::Marks::BLANK,
        };
        streams.number(setup);
        streams
    }

    fn number(&mut self, setup: &mut keep::Setup) {
        self.base = setup.bits(Self::BITS);
    }

    fn quit(&mut self, host: &mut P::Host) {
        if !mem::take(&mut self.used) {
            return;
        }
        for at in set::Bits(self.open) {
            match self.slots[at as usize].take() {
                Some(slot) => self.home(at as usize, slot, host),
                None => self.rise(seat::Seat(at as u8), host),
            }
        }
        self.marks.walk = live::Walk::new(N);
        self.marks.dues.rest();
    }

    fn settle(&mut self, host: &mut P::Host, growth: &mut u64) {
        for at in set::Bits(mem::take(&mut self.marks.held)) {
            if let Some(slot) = &mut self.slots[at as usize] {
                let far = slot.guest.message.far;
                far.settle(&mut slot.keep, host, growth);
            }
        }
    }

    fn rung(&mut self, bit: Option<u32>, host: &mut P::Host, growth: &mut u64) {
        if let Some(n) = bit
            && self.live & 1 << n != 0
            && let Some(Some(slot)) = self.slots.get_mut(n as usize)
        {
            let work = slot.guest.message.far.work(&mut slot.keep);
            work.rung(None, host, growth);
            self.marks.ready |= 1 << n;
            self.marks.held |= 1 << n;
        }
    }
}

impl<'d, P: io::Protocol<'d>, X, const N: usize> Streams<'d, P, X, N>
where
    P::Host: keep::Lent<keep::Slot<P::Work, X>>,
{
    pub fn at(&mut self, at: usize) -> Option<keep::Stream<'_, 'd, P, X>> {
        use slot::stream;
        let slot = self.slots.get_mut(at)?.as_mut()?;
        Some(stream(slot, &mut self.marks, (at, self.base)))
    }

    pub fn open(&mut self, own: X, host: &mut P::Host) -> Option<keep::Stream<'_, 'd, P, X>> {
        Some(self.vacant(host)?.begin().stay(own))
    }

    /// reserves the first free place
    pub fn seat(&mut self, host: &mut P::Host) -> Option<keep::Seat> {
        let seat = keep::Seat::new(self.open, N, host)?;
        self.used = true;
        self.open |= 1 << seat.0;
        Some(seat)
    }

    /// frees a reserved place
    pub fn rise(&mut self, seat::Seat(at): keep::Seat, host: &mut P::Host) {
        use crate::keep::Lent;
        self.open &= !(1 << at);
        host.stock().more += u32::from(self.open != 0);
    }

    /// a new stream in the first free place
    pub fn vacant(&mut self, host: &mut P::Host) -> Option<keep::Vacant<'_, 'd, P, X, N>> {
        let seat = keep::Seat::new(self.open, N, host)?;
        Some(self.sit(seat, host))
    }

    /// a new stream in a reserved place
    pub fn sit(&mut self, seat: keep::Seat, host: &mut P::Host) -> keep::Vacant<'_, 'd, P, X, N> {
        keep::Vacant {
            seat,
            slot: blank(host),
            streams: self,
        }
    }

    pub fn opens(&mut self) -> keep::Opens<'_, 'd, P, X> {
        keep::Opens {
            slots: &mut self.slots,
            used: &mut self.used,
            open: &mut self.open,
            live: &mut self.live,
            marks: &mut self.marks,
            base: self.base,
        }
    }

    /// the numbers of all live streams
    pub fn places(&self) -> impl Iterator<Item = usize> + use<'d, P, X, N> {
        set::Bits(self.live).map(|at| at as usize)
    }

    pub fn each(&self) -> impl Iterator<Item = (usize, &X)> {
        let places = self.places();
        places.filter_map(|at| Some((at, &self.slots[at].as_ref()?.guest.own)))
    }

    pub fn round(&mut self, now: timer::Tick) -> keep::Round {
        let marks = &mut self.marks;
        marks.walk.given = None;
        while let Some(at) = marks.dues.late(now) {
            marks.late |= 1 << at;
        }
        keep::Round {
            left: marks.ready | marks.late,
        }
    }

    pub fn next(&mut self, round: &mut keep::Round) -> Option<keep::Stream<'_, 'd, P, X>> {
        let marks = &mut self.marks;
        if let Some(at) = marks.walk.given.take() {
            marks.ready &= !(1 << at);
            marks.late &= !(1 << at);
        }
        round.left &= marks.ready | marks.late;
        let at = set::Bits(round.left).after(marks.walk.last + 1)?;
        round.left &= !(1 << at);
        marks.walk = live::Walk {
            last: at,
            given: Some(at),
        };
        self.at(at as usize)
    }

    pub fn due(&self) -> timer::Due {
        self.marks.dues.look()
    }

    fn home(&mut self, at: usize, held: slot::Held<P::Work, X>, host: &mut P::Host) {
        use crate::keep::{Lent, streams::slot::Slot};
        let (guest, mut slot) = held.take();
        guest.message.far.over(&mut slot.keep, host);
        drop(guest.own);
        host.stock().free.push(Slot(slot));
        self.rise(seat::Seat(at as u8), host);
        self.mute(at);
    }

    fn mute(&mut self, at: usize) {
        let mask = !(1u128 << at);
        let marks = &mut self.marks;
        self.live &= mask;
        marks.ready &= mask;
        marks.late &= mask;
        marks.held &= mask;
        if marks.walk.given == Some(at as u32) {
            marks.walk.given = None;
        }
        marks.dues.set(at, timer::Due::NONE);
    }

    pub fn end(&mut self, at: usize, host: &mut P::Host) {
        if let Some(Some(slot)) = self.slots.get_mut(at) {
            let far = mem::take(&mut slot.guest.message).far;
            far.over(&mut slot.keep, host);
            self.mute(at);
        }
    }

    pub fn close(&mut self, at: usize, host: &mut P::Host) {
        if let Some(slot) = self.slots.get_mut(at).and_then(Option::take) {
            self.home(at, slot, host);
        }
    }
}

fn blank<'d, W, X, H>(host: &mut H) -> keep::Slot<W, X>
where
    W: keep::Keep<'d, H>,
    H: keep::Lent<keep::Slot<W, X>>,
{
    let free = host.stock().free.pop();
    free.unwrap_or_else(|| W::make(host, &mut keep::Setup::new()).into())
}
