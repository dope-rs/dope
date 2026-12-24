use crate::{
    conn::{
        self,
        seat::{self, pick},
    },
    io, worker,
};
use dope::{queue, timer};
use o3::data::bytes;

pub struct Lane<'d, N, P: io::Protocol<'d>, const W: usize> {
    pub(crate) tally: seat::Tally,
    pub(crate) basin: queue::Basin<'d, seat::Lent<N, P>, W>,
    pub(crate) slow: seat::Stack<'d, conn::Slow<N>, queue::Tag<0>, P::Load>,
    /// memory for what the next rows leave over
    pub(crate) blank: Vec<pick::Blank<P::Load>>,
    pub(crate) told: bool,
}

impl<'d, N, P: io::Protocol<'d>, const W: usize> AsMut<seat::Tally> for Lane<'d, N, P, W> {
    #[inline(always)]
    fn as_mut(&mut self) -> &mut seat::Tally {
        &mut self.tally
    }
}

impl<'d, N: worker::Nat, P: io::Protocol<'d>, const W: usize> Lane<'d, N, P, W> {
    /// queues a receive if there is room beside the `kept` bytes
    pub(crate) fn wants(&mut self, rx: &mut pick::Rx, row: u32, kept: usize) {
        if let pick::Rx::Idle(next) = *rx
            && kept < P::RX
        {
            *rx = pick::Rx::Soon(next);
            self.tally.line.had(row, next == queue::Next::Now);
        }
    }

    fn left<'o>(&mut self, own: &'o mut pick::Busy<P::Load>) -> &'o mut pick::Left<P::Load> {
        if own.left.is_none() {
            own.left = self.blank.pop().map(pick::Blank::begin);
        }
        own.left.get_or_insert_default()
    }

    /// takes back what is empty
    pub(crate) fn clear(&mut self, own: &mut pick::Busy<P::Load>) {
        let Some(left) = own.left.take() else {
            return;
        };
        match left.blank() {
            Ok(blank) if self.blank.len() < self.blank.capacity() => self.blank.push(blank),
            Ok(_) => {}
            Err(left) => own.left = Some(left),
        }
    }

    /// lays the unread bytes in front of a window; `Full`: they are more than it brought, and stay
    pub(crate) fn whole(
        &mut self,
        own: &mut pick::Busy<P::Load>,
        window: &mut queue::Window<'d, seat::Lent<N, P>>,
    ) -> Result<(), queue::Full> {
        let Some(left) = &mut own.left else {
            return Ok(());
        };
        let bytes = left.came.rest.as_ref();
        let count = bytes.len();
        if count == 0 {
            return Ok(());
        }
        if count > window.as_ref().len() {
            return Err(queue::Full);
        }
        self.basin.behind(window, bytes)?;
        left.came.take(count);
        self.clear(own);
        Ok(())
    }

    /// copies unread bytes out of a window
    pub(crate) fn join(
        &mut self,
        own: &mut pick::Busy<P::Load>,
        page: queue::Window<'d, seat::Lent<N, P>>,
        taken: usize,
        now: timer::Tick,
    ) {
        let rest = &page.as_ref()[taken..];
        if !rest.is_empty() {
            let came = &mut self.left(own).came;
            let had = came.rest.as_ref().len();
            came.put(rest, now);
            if had < P::RX && had + rest.len() >= P::RX {
                use crate::conn::scale::RX;
                // the receive stops, and the kernel buffers the rest
                self.tally.growth += RX;
            }
        }
        self.basin.give(page);
    }

    /// sends what the kernel did not take at once
    pub(crate) fn trail<'q, C: queue::More>(
        &mut self,
        own: &mut pick::Busy<P::Load>,
        (row, slot): (u32, queue::Slot<'d>),
        (bytes, load): (Vec<u8>, Option<bytes::Rest<P::Load>>),
        step: io::Step,
        slots: queue::Slots<'q, 'd, C>,
    ) -> queue::Slots<'q, 'd, C::Less> {
        use crate::conn::seat::{Out, pick::Tx};
        use dope::queue::Haul;
        let mut cargo = self.slow.take(row);
        let count = bytes.len();
        let after = match load {
            Some(rest) if count == 0 => {
                cargo.put(None, Out::Load(rest));
                None
            }
            load => {
                cargo.put(None, Out::Bytes(bytes));
                Some(load)
            }
        };
        let (flight, slots) = cargo.submit::<Haul, _>(slots, slot);
        self.left(own).tx = match after {
            None => Tx::Load(flight, step, P::TX as u32),
            Some(None) => Tx::Bytes(flight, step, count),
            Some(Some(rest)) => Tx::Head(flight, step, count, rest),
        };
        slots
    }

    /// gives a window back; `Some` if the receive has ended
    #[inline(always)]
    pub(crate) fn back(&mut self, came: queue::Came<'d, seat::Lent<N, P>>) -> Option<queue::Next> {
        let next = came.next();
        self.basin.give(came.window);
        next
    }
}
