use crate::{
    conn::{
        self,
        seat::{self, own},
    },
    io, worker,
};
use dope::queue;
use dope_sys::kernel;
use o3::data::bytes;
use std::mem;

pub struct Lane<'d, N, L> {
    pub(crate) tally: seat::Tally,
    pub(crate) pages: queue::Lane<'d, conn::At<N>, queue::Page<'d>>,
    pub(crate) slow: seat::Stack<'d, conn::Slow<N>, conn::At<N>, L>,
}

impl<N, L> AsMut<seat::Tally> for Lane<'_, N, L> {
    #[inline(always)]
    fn as_mut(&mut self) -> &mut seat::Tally {
        &mut self.tally
    }
}

impl<'d, N: worker::Nat, L: AsRef<[u8]>> Lane<'d, N, L> {
    pub(crate) fn send<'q, C: queue::More>(
        &mut self,
        tx: &mut own::Tx<'d, conn::At<N>>,
        load: Option<bytes::Rest<L>>,
        step: io::Step,
        slot: queue::Slot<'d>,
        slots: queue::Slots<'q, 'd, C>,
    ) -> seat::Fly<queue::Slots<'q, 'd, C>, queue::Slots<'q, 'd, C::Less>> {
        use dope::queue::Half;
        if let Some(answer) = tx.answer() {
            *answer = step;
            return seat::Fly::Old(slots.skip());
        }
        if load.is_none() && matches!(tx, own::Tx::Home(page) if page.rest().is_empty()) {
            return seat::Fly::None(slots);
        }
        let own::Tx::Home(page) = mem::replace(tx, own::Tx::Gone) else {
            kernel::raw::Native::invalid(format_args!("missing output"))
        };
        let head = page.rest().len() as u32;
        let size = load.as_ref().map_or(0, |rest| rest.as_ref().len());
        self.tally.said = self.tally.said.wrapping_add(head as usize + size);
        let (front, tail) = Half::cut(page);
        if let Some(rest) = load {
            use crate::conn::seat::Out;
            let mut cargo = self.slow.take(front.owner());
            cargo.put(Some(front), Out::Load(rest));
            let (flight, slots) = cargo.submit::<queue::Haul, _>(slots, slot);
            *tx = own::Tx::Flying(tail, flight, head, step);
            return seat::Fly::New(slots);
        }
        let (flight, slots) = front.submit(slots, slot);
        *tx = own::Tx::Page(tail, flight, step);
        seat::Fly::New(slots)
    }

    #[inline(never)]
    pub(crate) fn land<'q, P: io::Protocol<'d, Load = L>>(
        &mut self,
        tx: &mut own::Tx<'d, conn::At<N>>,
        seat::Landing { mut cargo, sent }: seat::Landing<'d, conn::Slow<N>, conn::At<N>, L>,
        ending: bool,
        slot: queue::Slot<'d>,
        slots: queue::Slots<'q, 'd, queue::Two>,
    ) -> Result<(seat::Landed, queue::Slots<'q, 'd, queue::Two>), seat::Stay> {
        let (front, body) = match sent {
            Ok(n) if !ending => cargo.land(n),
            _ => cargo.pop(),
        };
        let (page, step, mut left, head) = match mem::replace(tx, own::Tx::Gone) {
            own::Tx::Flying(tail, _, head, step) => {
                let Some(front) = front else {
                    let Ok(n) = sent else {
                        kernel::raw::Native::invalid(format_args!("missing head"))
                    };
                    let (flight, _) = cargo.submit::<queue::Haul, _>(slots, slot);
                    *tx = own::Tx::Flying(tail, flight, head - n, step);
                    return Err(seat::Stay::Old);
                };
                let page = own::Tx::join(front, tail, &self.pages);
                (page, step, P::TX as u32, head)
            }
            own::Tx::Alone(page, _, left, step) => (page, step, left, 0),
            _ => kernel::raw::Native::invalid(format_args!("unarmed haul")),
        };
        if let Ok(n) = sent
            && body.is_none()
        {
            use crate::conn::seat::advance;
            let age = advance(&mut left, n - head, P::TX as u32);
            let (flight, _) = cargo.submit::<queue::Haul, _>(slots, slot);
            *tx = own::Tx::Alone(page, flight, left, step);
            return Err(age);
        }
        self.slow.give(cargo);
        Ok((tx.home(page, step, sent, false), slots))
    }
}
