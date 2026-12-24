use crate::{
    conn::{
        self, life,
        seat::{self, own, sealed},
    },
    io::{self, tcp},
    worker,
};
use dope::{queue, timer, wake};
use dope_sys::kernel;
use o3::{data::bytes, proof::outcome};
use std::mem;

/// seats of rows that own their buffers
pub struct Owned<'d, P: io::Protocol<'d>, N> {
    pub(crate) lane: own::Lane<'d, N, P::Load>,
    wave: (),
    loans: queue::Loans<'d, crate::conn::At<N>, queue::Page<'d>, seat::Pair<'d>>,
}

impl<'d, P: io::Protocol<'d>, N: worker::Nat> Owned<'d, P, N> {
    /// handles a completion of its own lanes
    pub(crate) fn one<K>(
        conns: &mut conn::Conns<'d, K, N>,
        event: worker::Other<'_, 'd>,
        now: timer::Tick,
        host: &mut P::Host,
        bell: &'d wake::Bell,
    ) -> Result<(), outcome::Dry>
    where
        K: conn::Kind<'d, Protocol = P, Intake: sealed::Sealed<Seats<'d, P, N> = Self>>,
    {
        use crate::conn::life::{Door, Event};
        use dope::queue::{Haul, Recv, Shut};
        let lane = &conns.seats.lane;
        let (row, land, slots) = match event.once::<crate::conn::At<N>, Recv>() {
            Ok((receipt, slots)) => {
                let (tail, read, _) = queue::Half::land(&lane.pages, receipt);
                (tail.owner(), own::Land::Read(tail, read), slots)
            }
            Err(event) => match event.once::<crate::conn::At<N>, queue::Send>() {
                Ok((receipt, slots)) => {
                    let (front, sent, _) = queue::Half::land(&lane.pages, receipt);
                    (front.owner(), own::Land::Sent(front, sent), slots)
                }
                Err(event) => match event.once::<crate::conn::At<N>, Shut>() {
                    Ok((receipt, slots)) => {
                        let (row, result, _) = receipt.read();
                        (row, own::Land::Shut(result), slots)
                    }
                    Err(event) => match event.once::<conn::Slow<N>, Haul>() {
                        Ok((receipt, slots)) => {
                            let (row, landing) = lane.slow.home(receipt);
                            (row, own::Land::Haul(landing), slots)
                        }
                        Err(event) => return K::Door::land(conns, event, now, host, bell),
                    },
                },
            },
        };
        conns.step(row, Event::Land(land), now, host, bell, slots);
        Ok(())
    }

    pub(crate) fn new(
        pages: seat::Pair<'d>,
        rows: &'d mut [mem::MaybeUninit<queue::Page<'d>>],
        loads: &'d mut [mem::MaybeUninit<own::Cargo<'d, N, P::Load>>],
        field: queue::Lease<'d, crate::conn::At<N>>,
        slow: queue::Lease<'d, conn::Slow<N>>,
    ) -> Self {
        use crate::conn::seat::Stack;
        let (pages, loans) = field.lane(rows, pages);
        Self {
            lane: own::Lane {
                growth: 0,
                pages,
                slow: Stack::new(slow, loads),
            },
            wave: (),
            loans,
        }
    }
}

impl<'d, P: io::Protocol<'d>, N: worker::Nat> seat::Seats<'d, P> for Owned<'d, P, N> {
    type Field = crate::conn::At<N>;
    type Wire = own::Wire<'d, crate::conn::At<N>>;
    /// when the last input landed
    type Own = Option<timer::Tick>;
    type Lane = own::Lane<'d, N, P::Load>;
    type Wave = ();

    fn growth(&mut self) -> &mut u64 {
        &mut self.lane.growth
    }

    fn grown(lane: &mut Self::Lane) -> &mut u64 {
        &mut lane.growth
    }

    fn make(&mut self, row: u32) -> Self::Wire {
        let (Some(mut rx), Some(mut tx)) = (self.loans.next(), self.loans.next()) else {
            kernel::raw::Native::invalid(format_args!("pages for row {row}"))
        };
        rx.owner = row;
        tx.owner = row;
        own::Wire {
            rx: own::Rx::Home(rx),
            tx: own::Tx::Home(tx),
            need: false,
        }
    }

    fn parts(&mut self) -> (&mut Self::Lane, &mut ()) {
        (&mut self.lane, &mut self.wave)
    }
}

impl<'d, P: io::Protocol<'d>, N: worker::Nat> seat::Wires<'d, P> for Owned<'d, P, N> {
    fn back<D: life::Door<'d, P>>(
        wire: &mut Self::Wire,
        lane: &Self::Lane,
        hold: &P::Hold,
        host: &mut P::Host,
    ) -> Result<(), outcome::Dry> {
        D::back(hold, host, &lane.pages, &mut wire.rx);
        if wire.need { Ok(()) } else { Err(outcome::Dry) }
    }

    fn lend<D: life::Door<'d, P>>(wire: &mut Self::Wire, hold: &P::Hold, host: &mut P::Host) {
        D::lend(hold, host, &mut wire.rx);
    }

    fn arm<'q, const DRAIN: bool, D: life::Door<'d, P>, C: queue::More>(
        wire: &mut Self::Wire,
        _: &mut Self::Lane,
        (_, slot): (u32, queue::Slot<'d>),
        _: usize,
        slots: queue::Slots<'q, 'd, C>,
    ) -> queue::Slots<'q, 'd, C::Less> {
        if D::DIAL {
            wire.need = matches!(wire.rx, own::Rx::Lent(None, false));
        }
        let mut page = match mem::replace(&mut wire.rx, own::Rx::Gone) {
            own::Rx::Home(page) => page,
            other => {
                wire.rx = other;
                return slots.skip();
            }
        };
        if DRAIN || page.rest().is_empty() {
            page.restart(0);
        } else if page.space().spare() == 0 && page.pack() == 0 {
            wire.rx = own::Rx::Home(page);
            return slots.skip();
        }
        let (front, tail) = queue::Half::cut(page);
        let (flight, slots) = tail.submit(slots, slot);
        wire.rx = own::Rx::Here(front, flight);
        slots
    }

    fn answer<'s>(wire: &'s mut Self::Wire, _: &'s mut Self::Own) -> Option<&'s mut io::Step> {
        wire.tx.answer()
    }

    fn can_hear<D: life::Door<'d, P>>(wire: &Self::Wire) -> bool {
        match wire.rx {
            own::Rx::Here(..) => true,
            own::Rx::Lent(ref flight, _) if D::DIAL => flight.is_some() || wire.need,
            _ => false,
        }
    }

    fn is_ended<D: life::Door<'d, P>>(wire: &Self::Wire) -> bool {
        matches!(wire.rx, own::Rx::Ended(_)) || D::DIAL && matches!(wire.rx, own::Rx::Lent(_, true))
    }

    fn is_out(wire: &Self::Wire, _: &Self::Own) -> bool {
        wire.tx.is_out()
    }

    fn is_away(wire: &Self::Wire, _: &Self::Own) -> bool {
        wire.rx.is_out() || wire.tx.is_out()
    }

    fn close<D: life::Door<'d, P>>(wire: &mut Self::Wire) -> Result<(), outcome::Dry> {
        if D::DIAL && matches!(wire.rx, own::Rx::Lent(..)) {
            return Err(outcome::Dry);
        }
        wire.need = false;
        let (own::Rx::Home(mut rx) | own::Rx::Ended(mut rx), own::Tx::Home(tx)) =
            (mem::replace(&mut wire.rx, own::Rx::Gone), &mut wire.tx)
        else {
            kernel::raw::Native::invalid(format_args!("seat in flight"))
        };
        rx.restart(0);
        wire.rx = own::Rx::Home(rx);
        tx.mark(0..0);
        Ok(())
    }
}

impl<'d, P: io::Protocol<'d>, N: worker::Nat> seat::Turns<'d, P> for Owned<'d, P, N> {
    type Page = ();
    type Land<'q> = own::Land<'d, N, P::Load>;
    type Said<'w>
        = Option<bytes::Rest<P::Load>>
    where
        Self: 'w;

    #[inline(always)]
    fn land<'q, K: conn::Kind<'d, Protocol = P>>(
        seat::Place {
            wire,
            lane,
            slot,
            block,
            ..
        }: &mut seat::Place<'_, 'd, P, Self>,
        (): &mut (),
        land: Self::Land<'_>,
        ending: bool,
        now: timer::Tick,
        slots: queue::Slots<'q, 'd, queue::Two>,
    ) -> Result<(seat::Landed, (), queue::Slots<'q, 'd, queue::Two>), seat::Stay> {
        use crate::conn::{life::Door, seat::Landing};
        if !K::Door::DIAL
            && let own::Land::Sent(_, Ok(n)) | own::Land::Haul(Landing { sent: Ok(n), .. }) = &land
        {
            lane.growth += u64::from(*n);
        }
        let seen = match land {
            own::Land::Sent(mut front, sent) => {
                let short = !front.input().get_mut().is_empty();
                wire.tx.sent(front, &lane.pages, sent, short)
            }
            own::Land::Haul(land) => {
                let (seen, slots) = lane.land::<P>(&mut wire.tx, land, ending, *slot, slots)?;
                return Ok((seen, (), slots));
            }
            own::Land::Read(tail, read) => {
                use dope_sys::ring::Transfer;
                let own::Rx::Here(front, _) = mem::replace(&mut wire.rx, own::Rx::Gone) else {
                    kernel::raw::Native::invalid(format_args!("unarmed receive"))
                };
                let page = front.join(tail, &lane.pages);
                if read == Ok(0) {
                    wire.rx = own::Rx::Ended(page);
                    return Ok((seat::Landed::End, (), slots));
                }
                wire.rx = own::Rx::Home(page);
                match read {
                    Err(Transfer::Closed(e) | Transfer::Failed(e)) => seat::Landed::Failed(e),
                    Ok(_) => {
                        block.guest.own = Some(now);
                        seat::Landed::Read
                    }
                }
            }
            own::Land::Shut(result) => seat::Landed::Shut(result),
        };
        Ok((seen, (), slots))
    }

    fn run<'w, A: io::Pace>(
        seat::Place {
            row,
            wire,
            fin,
            block,
            lane,
            ..
        }: &mut seat::Place<'_, 'd, P, Self>,
        (): &'w mut (),
        (): (),
        mut site: seat::Site<'_, 'd, P>,
    ) -> (seat::Next<P::Error>, Self::Said<'w>)
    where
        Self: 'w,
    {
        use crate::io::tcp::Tcp;
        use o3::store::slot::Lodge;
        let ended = matches!(wire.rx, own::Rx::Ended(_));
        let mut input = match &mut wire.rx {
            own::Rx::Home(page) | own::Rx::Ended(page) => page.input(),
            own::Rx::Here(front, _) => front.input(),
            own::Rx::Gone | own::Rx::Lent(..) => {
                kernel::raw::Native::invalid(format_args!("turn without input"))
            }
        };
        let busy = wire.tx.is_out();
        let out = match &mut wire.tx {
            own::Tx::Home(page) | own::Tx::Alone(page, ..) => page.space(),
            own::Tx::Page(tail, ..) | own::Tx::Flying(tail, ..) => tail.space(),
            own::Tx::Gone => kernel::raw::Native::invalid(format_args!("turn without output")),
        };
        let past = tcp::Held {
            at: input.at() as u32,
            landed: block.guest.own,
            ended,
            busy,
            from: out.count(),
            fin,
            out,
        };
        let mut tcp = Tcp::new::<A>(past, input.get_mut(), (site.shared, *row));
        let Lodge { guest, keep } = &mut **block;
        let said = site.turn((&mut guest.message, keep), &mut lane.growth, &mut tcp);
        let Tcp { taken, load, .. } = tcp;
        input.take(taken as usize);
        let step = said.map(|said| {
            let now = site.shared.now;
            guest.until = said.due();
            guest.message.turned::<A>(now, said.step(), said.is_moved());
            Some(said.step())
        });
        (step, load)
    }

    fn send<'q, C: queue::More>(
        seat::Place {
            wire, lane, slot, ..
        }: &mut seat::Place<'_, 'd, P, Self>,
        load: Option<bytes::Rest<P::Load>>,
        step: io::Step,
        slots: queue::Slots<'q, 'd, C>,
    ) -> seat::Fly<queue::Slots<'q, 'd, C>, queue::Slots<'q, 'd, C::Less>> {
        lane.send(&mut wire.tx, load, step, *slot, slots)
    }

    fn lose(seat::Place { wire, .. }: &mut seat::Place<'_, 'd, P, Self>) {
        wire.rx = match mem::replace(&mut wire.rx, own::Rx::Gone) {
            own::Rx::Home(page) => own::Rx::Ended(page),
            other => other,
        };
        if let own::Tx::Home(page) = &mut wire.tx {
            page.mark(0..0);
        }
    }
}
