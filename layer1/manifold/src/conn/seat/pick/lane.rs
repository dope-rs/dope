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
    pub(crate) growth: u64,
    pub(crate) basin: queue::Basin<'d, seat::Lent<N, P>, W>,
    pub(crate) slow: seat::Stack<'d, conn::Slow<N>, queue::Tag<0>, P::Load>,
    pub(crate) line: pick::Line,
    /// bytes that turns have sent, copied or lent, wrapping
    pub(crate) said: usize,
    pub(crate) told: bool,
}

impl<'d, N: worker::Nat, P: io::Protocol<'d>, const W: usize> Lane<'d, N, P, W> {
    /// queues a receive if there is room beside the `kept` bytes
    pub(crate) fn wants(&mut self, rx: &mut pick::Rx, row: u32, kept: usize) {
        if let pick::Rx::Idle(next) = *rx
            && kept < P::RX
        {
            *rx = pick::Rx::Soon(next);
            self.line.had(row, next == queue::Next::Now);
        }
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
            let came = &mut own.left().came;
            let had = came.rest.as_ref().len();
            came.put(rest, now);
            if had < P::RX && had + rest.len() >= P::RX {
                use crate::conn::scale::RX;
                // the receive stops, and the kernel buffers the rest
                self.growth += RX;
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
        own.left().tx = match after {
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
