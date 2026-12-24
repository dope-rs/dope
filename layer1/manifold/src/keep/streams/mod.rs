use crate::{
    io,
    keep::{self, live},
};
use dope::timer;
use o3::data::set;
use std::mem;

mod book;
pub(super) mod opens;
pub(super) mod seat;
pub(super) mod slot;
pub(super) mod turned;
pub(super) mod vacant;

pub(crate) use book::Book;

pub struct Streams<'d, P: io::Protocol<'d>, X, const N: usize> {
    slots: [Option<slot::Held<P::Work, X>>; N],
    pub(crate) book: Book<[timer::Due; N]>,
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
            slots: [const { None }; N],
            book: Book::BLANK,
        };
        streams.number(setup);
        streams
    }

    fn number(&mut self, setup: &mut keep::Setup) {
        self.book.base = setup.bits(Self::BITS);
    }

    fn quit(&mut self, host: &mut P::Host) {
        if !mem::take(&mut self.book.used) {
            return;
        }
        for at in set::Bits(self.book.open) {
            match self.slots[at as usize].take() {
                Some(slot) => self.home(at as usize, slot, host),
                None => self.rise(seat::Seat(at as u8)),
            }
        }
        self.book.marks.walk = live::Walk::new(N);
        self.book.marks.dues.rest();
    }

    fn settle(&mut self, host: &mut P::Host, seen: &io::Seen<'_, 'd>) {
        for at in set::Bits(mem::take(&mut self.book.marks.held)) {
            if let Some(slot) = &mut self.slots[at as usize] {
                let far = slot.guest.message.far;
                far.settle(&mut slot.keep, host, seen);
            }
        }
    }

    fn rung(&mut self, bit: Option<u32>, host: &mut P::Host) {
        if let Some(n) = bit
            && self.book.live & 1 << n != 0
            && let Some(Some(slot)) = self.slots.get_mut(n as usize)
        {
            let work = slot.guest.message.far.work(&mut slot.keep);
            work.rung(None, host);
            self.book.marks.ready |= 1 << n;
            self.book.marks.held |= 1 << n;
        }
    }
}

impl<'d, P: io::Protocol<'d>, X, const N: usize> Streams<'d, P, X, N>
where
    P::Host: keep::Lent<keep::Slot<P::Work, X>>,
{
    /// how many there may be, and what each costs beyond the first
    const MOST: (usize, usize) = (N, keep::Slot::<P::Work, X>::SIZE);

    pub fn at(&mut self, at: usize) -> Option<keep::Stream<'_, 'd, P, X>> {
        use slot::stream;
        let slot = self.slots.get_mut(at)?.as_mut()?;
        Some(stream(slot, &mut self.book.marks, (at, self.book.base)))
    }

    /// `None`: all are in use, or the worker has no room for one more
    pub fn open(
        &mut self,
        own: X,
        host: &mut P::Host,
        seen: &io::Seen<'_, 'd>,
    ) -> Option<keep::Stream<'_, 'd, P, X>> {
        Some(self.vacant(host, seen)?.begin().stay(own))
    }

    /// reserves the first free place
    pub fn seat(&mut self, seen: &io::Seen<'_, 'd>) -> Option<keep::Seat> {
        let book = &mut self.book;
        let seat = book.paid.seat(book.open, Self::MOST, seen)?;
        book.used = true;
        book.open |= 1 << seat.0;
        Some(seat)
    }

    /// frees a reserved place
    pub fn rise(&mut self, seat::Seat(at): keep::Seat) {
        self.book.open &= !(1 << at);
        if self.book.open == 0 {
            self.book.paid.rest();
        }
    }

    /// a new stream in the first free place
    pub fn vacant(
        &mut self,
        host: &mut P::Host,
        seen: &io::Seen<'_, 'd>,
    ) -> Option<keep::Vacant<'_, 'd, P, X, N>> {
        let seat = self.book.paid.seat(self.book.open, Self::MOST, seen)?;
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
            book: &mut self.book,
        }
    }

    /// the numbers of all live streams
    pub fn places(&self) -> impl Iterator<Item = usize> + use<'d, P, X, N> {
        set::Bits(self.book.live).map(|at| at as usize)
    }

    pub fn each(&self) -> impl Iterator<Item = (usize, &X)> {
        let places = self.places();
        places.filter_map(|at| Some((at, &self.slots[at].as_ref()?.guest.own)))
    }

    pub fn round(&mut self, now: timer::Tick) -> keep::Round {
        let marks = &mut self.book.marks;
        marks.walk.given = None;
        while let Some(at) = marks.dues.late(now) {
            marks.late |= 1 << at;
        }
        keep::Round {
            left: marks.ready | marks.late,
        }
    }

    pub fn next(&mut self, round: &mut keep::Round) -> Option<keep::Stream<'_, 'd, P, X>> {
        let marks = &mut self.book.marks;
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
        self.book.marks.dues.look()
    }

    fn home(&mut self, at: usize, held: slot::Held<P::Work, X>, host: &mut P::Host) {
        use crate::keep::streams::slot::Slot;
        let (guest, mut slot) = held.take();
        guest.message.far.over(&mut slot.keep, host);
        drop(guest.own);
        back(Slot(slot), host);
        self.rise(seat::Seat(at as u8));
        self.mute(at);
    }

    fn mute(&mut self, at: usize) {
        let mask = !(1u128 << at);
        let marks = &mut self.book.marks;
        self.book.live &= mask;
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

fn back<'d, W, X, H>(slot: keep::Slot<W, X>, host: &mut H)
where
    W: keep::Keep<'d, H>,
    H: keep::Lent<keep::Slot<W, X>>,
{
    if let Some(slot) = host.stock().give(slot) {
        free(slot, host);
    }
}

#[cold]
fn free<'d, W, X, H>(slot::Slot(own): keep::Slot<W, X>, host: &mut H)
where
    W: keep::Keep<'d, H>,
{
    own.keep.free(host);
}

fn blank<'d, W, X, H>(host: &mut H) -> keep::Slot<W, X>
where
    W: keep::Keep<'d, H>,
    H: keep::Lent<keep::Slot<W, X>>,
{
    match host.stock().free.pop() {
        Some(slot) => slot,
        None => make(host),
    }
}

#[cold]
fn make<'d, W, X, H>(host: &mut H) -> keep::Slot<W, X>
where
    W: keep::Keep<'d, H>,
{
    W::make(host, &mut keep::Setup::new()).into()
}
