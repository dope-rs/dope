use crate::{
    conn::{
        self, life,
        seat::{self, own, sealed},
    },
    io::{self, tcp},
    worker,
};
use dope::{queue, timer, wake};
use dope_sys::{kernel, ring};
use o3::{data::bytes, proof::outcome};
use std::{mem, ops};

type Half<'d, N> = queue::Half<'d, crate::conn::At<N>, queue::Send>;

/// a landed answer that its row has to look at, given back with the entries
type Back<'q, 'd, N> = (
    Half<'d, N>,
    Result<u32, ring::Transfer>,
    queue::Slots<'q, 'd, queue::Two>,
);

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
        use dope::queue::{Haul, Recv, Shut, Untaken};
        let lane = &conns.seats.lane;
        let (row, land, slots) = match event.once::<crate::conn::At<N>, Recv>() {
            Ok((receipt, slots)) => {
                let (tail, read, _) = queue::Half::land(&lane.pages, receipt);
                (tail.owner(), own::Land::Read(tail, read), slots.skip())
            }
            Err(event) => match event.once::<crate::conn::At<N>, queue::Send>() {
                Ok((receipt, slots)) => {
                    let (front, sent, _) = queue::Half::land(&lane.pages, receipt);
                    let row = front.owner();
                    match Self::home(conns, row, (front, sent), (now, host, bell), slots.skip()) {
                        Ok(()) => return Ok(()),
                        Err((front, sent, slots)) => (row, own::Land::Sent(front, sent), slots),
                    }
                }
                Err(event) => match event.once::<crate::conn::At<N>, Shut>() {
                    Ok((receipt, slots)) => {
                        let (row, result, _) = receipt.read();
                        (row, own::Land::Shut(result), slots.skip())
                    }
                    Err(event) => match event.once::<conn::Slow<N>, Haul>() {
                        Ok((receipt, slots)) => {
                            let (row, landing) = lane.slow.home(receipt);
                            (row, own::Land::Haul(landing), slots.skip())
                        }
                        Err(event) => match event.once::<crate::conn::At<N>, Untaken>() {
                            Ok((receipt, slots)) => {
                                let (row, left, _) = receipt.read();
                                (row, own::Land::Left(left), slots.skip())
                            }
                            Err(event) => match event.once::<conn::Slow<N>, Untaken>() {
                                Ok((receipt, _)) => {
                                    let (row, left, _) = receipt.read();
                                    use crate::conn::purse::Roads;
                                    Roads::heard(conns, row, left, now);
                                    return Ok(());
                                }
                                Err(event) => {
                                    return K::Door::land(conns, event, now, host, bell);
                                }
                            },
                        },
                    },
                },
            },
        };
        let mark = conns.seats.lane.tally.mark();
        conns.step(row, Event::Land(land), now, host, bell, slots);
        conns.seats.lane.tally.sent(mark);
        Ok(())
    }

    /// a whole answer is out and its row only waits for its peer again: no turn
    fn home<'q, K>(
        conns: &mut conn::Conns<'d, K, N>,
        row: u32,
        (mut front, sent): (Half<'d, N>, Result<u32, ring::Transfer>),
        (now, host, bell): (timer::Tick, &mut P::Host, &'d wake::Bell),
        slots: queue::Slots<'q, 'd, queue::Two>,
    ) -> Result<(), Back<'q, 'd, N>>
    where
        K: conn::Kind<'d, Protocol = P, Intake: sealed::Sealed<Seats<'d, P, N> = Self>>,
    {
        use crate::{
            conn::{
                life::{Phase, Stage, Talk},
                seat::Wires as _,
            },
            io::{Pace, tcp::Fin},
        };
        let at = &mut conns.rows[row as usize];
        let lane = &mut conns.seats.lane;
        if let Stage::Open(Talk { phase, .. }) = &mut at.stage
            && let Phase::Live(seat) = &mut *phase
            && sent.is_ok()
            && let Some(step @ (io::Step::Rest | io::Step::Read)) = at.wire.tx.whole(&mut front)
            && at.wire.rx.is_free()
            && matches!(at.fin, Fin::Open)
        {
            at.wire.tx.blank(front, &lane.pages);
            let guest = &seat.guest;
            let (until, read) = (guest.until, guest.message.read);
            let due = if step == io::Step::Rest {
                at.seen = Some(now);
                if let Phase::Live(seat) = mem::replace(phase, Phase::Rest(until.is_none())) {
                    conns.stock.spare.rise(seat, host);
                }
                until.or(now.after(K::Pace::IDLE))
            } else {
                until.or(read)
            };
            let slot = (row, at.slot);
            Self::arm::<false, K, _>(&mut at.wire, lane, slot, 0, slots);
            conns.over(row, due, bell);
            return Ok(());
        }
        Err((front, sent, slots))
    }

    /// receives into its page, at once or in the line of those whose peers never pause
    fn hears<'q, const DRAIN: bool, C: queue::More>(
        wire: &mut own::Wire<'d, crate::conn::At<N>>,
        lane: &mut own::Lane<'d, N, P::Load>,
        (row, slot): (u32, queue::Slot<'d>),
        most: u32,
        slots: queue::Slots<'q, 'd, C>,
    ) -> queue::Slots<'q, 'd, C::Less> {
        wire.need = false;
        let own::Rx::Home(page) = &mut wire.rx else {
            return slots.skip();
        };
        // the last receive filled it, so the peer sends on
        let is_full = page.space().spare() == 0;
        if DRAIN || page.rest().is_empty() {
            page.restart(0);
        } else if is_full && page.pack() == 0 {
            return slots.skip();
        }
        if is_full && lane.tally.hear(most).is_err() {
            wire.soon = true;
            lane.tally.line.over(row);
        }
        if wire.soon {
            return slots.skip();
        }
        wire.hear(slot, slots)
    }

    pub(crate) fn new(
        pages: seat::Pair<'d>,
        rows: &'d mut [mem::MaybeUninit<queue::Page<'d>>],
        loads: &'d mut [mem::MaybeUninit<own::Cargo<'d, N, P::Load>>],
        field: queue::Lease<'d, crate::conn::At<N>>,
        slow: queue::Lease<'d, conn::Slow<N>>,
    ) -> Self {
        use crate::conn::seat::{Stack, Tally};
        let count = loads.len();
        let (pages, loans) = field.lane(rows, pages);
        Self {
            lane: own::Lane {
                tally: Tally::new(count),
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

    fn ask(
        &mut self,
        (_, slot): (u32, queue::Slot<'d>),
        wire: &mut Self::Wire,
        _: usize,
        slots: queue::Slots<'_, 'd, queue::One>,
    ) {
        if mem::take(&mut wire.soon) {
            wire.need = matches!(wire.rx, own::Rx::Lent(None, false));
            wire.hear(slot, slots);
        }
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
            soon: false,
            goes: false,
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
        if D::DIAL && matches!(wire.rx, own::Rx::Lent(..)) {
            D::back(hold, host, &lane.pages, &mut wire.rx);
        }
        if wire.need { Ok(()) } else { Err(outcome::Dry) }
    }

    fn lend<D: life::Door<'d, P>>(wire: &mut Self::Wire, hold: &P::Hold, host: &mut P::Host) {
        D::lend(hold, host, &mut wire.rx);
    }

    fn stop(wire: &mut Self::Wire) {
        wire.soon = false;
    }

    fn arm<'q, const DRAIN: bool, K: conn::Kind<'d, Protocol = P>, C: queue::More>(
        wire: &mut Self::Wire,
        lane: &mut Self::Lane,
        (row, slot): (u32, queue::Slot<'d>),
        _: usize,
        slots: queue::Slots<'q, 'd, C>,
    ) -> queue::Slots<'q, 'd, C::Less> {
        use crate::{conn::life::Door, io::Pace};
        match wire.rx {
            own::Rx::Home(_) => {
                let most = K::Pace::SHARE.div_ceil(P::RX as u32);
                Self::hears::<DRAIN, C>(wire, lane, (row, slot), most, slots)
            }
            // its desk has the page, and asks when it gives it back
            own::Rx::Lent(None, false) if K::Door::DIAL => {
                wire.need = true;
                slots.skip()
            }
            _ => slots.skip(),
        }
    }

    fn answer<'s>(wire: &'s mut Self::Wire, _: &'s mut Self::Own) -> Option<&'s mut io::Step> {
        wire.tx.answer()
    }

    fn can_hear<D: life::Door<'d, P>>(wire: &Self::Wire) -> bool {
        match wire.rx {
            own::Rx::Here(..) => true,
            own::Rx::Lent(Some(_), _) if D::DIAL => true,
            _ => wire.soon || wire.need,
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
        (wire.need, wire.soon, wire.goes) = (false, false, false);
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

    fn owe(place: &mut seat::Place<'_, 'd, P, Self>, _: io::Step) -> ops::ControlFlow<()> {
        if mem::replace(&mut place.wire.goes, true) {
            ops::ControlFlow::Break(())
        } else {
            ops::ControlFlow::Continue(())
        }
    }

    fn owed(place: &mut seat::Place<'_, 'd, P, Self>) -> Option<io::Step> {
        mem::take(&mut place.wire.goes).then_some(io::Step::Spent)
    }

    #[inline(always)]
    fn land<'q, K: conn::Kind<'d, Protocol = P>>(
        seat::Place {
            row,
            wire,
            lane,
            slot,
            block,
            pass,
            ..
        }: &mut seat::Place<'_, 'd, P, Self>,
        (): &mut (),
        land: Self::Land<'_>,
        ending: bool,
        now: timer::Tick,
        slots: queue::Slots<'q, 'd, queue::Two>,
    ) -> Result<(seat::Landed, (), queue::Slots<'q, 'd, queue::Two>), seat::Stay> {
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
                    Err(ring::Transfer::Closed(e) | ring::Transfer::Failed(e)) => {
                        seat::Landed::Failed(e)
                    }
                    Ok(count) => {
                        block.guest.own = Some(now);
                        let _ = pass.owner(*row).fills(count.into());
                        pass.owner(*row).came(count);
                        seat::Landed::Read
                    }
                }
            }
            own::Land::Shut(result) => seat::Landed::Shut(result),
            own::Land::Left(left) => seat::Landed::Left(left),
        };
        Ok((seen, (), slots))
    }

    fn run<'w, A: io::Pace>(
        seat::Place {
            row,
            wire,
            fin,
            block,
            pass,
            ..
        }: &mut seat::Place<'_, 'd, P, Self>,
        (): &'w mut (),
        (): (),
        mut site: seat::Site<'_, 'd, P>,
    ) -> (seat::Next<P::Error>, Self::Said<'w>)
    where
        Self: 'w,
    {
        use crate::{
            io::{Input, Seen},
            keep::Said,
        };
        use o3::store::slot::Lodge;
        wire.goes = false;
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
            busy,
            from: out.count(),
            fin,
            out,
        };
        let (now, at) = (site.shared.now, input.at() as u32);
        let seen = Seen {
            now,
            landed: block.guest.own,
            ended,
            part: 0,
            row: *row,
            pass: site.shared,
        };
        let come = (seen, Input::new(input.get_mut(), at));
        let Lodge { guest, keep } = &mut **block;
        let message = (&mut guest.message, keep);
        let (said, read, load) = site.turn::<A, _>(message, come, past);
        input.take((read - at) as usize);
        let step = said.map(|Said { pause, moved }| {
            guest.until = pause.due;
            guest.message.turned::<A>(now, pause.step, moved);
            match pause.step {
                // the kernel holds both ways as wide as they need it
                io::Step::Read if moved => pass.owner(*row).flows(),
                io::Step::Room => {
                    let owner = pass.owner(*row);
                    owner.room(2 * P::TX);
                    owner.widen();
                }
                _ => {}
            }
            Some(pause.step)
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
        (wire.need, wire.soon) = (false, false);
        wire.rx = match mem::replace(&mut wire.rx, own::Rx::Gone) {
            own::Rx::Home(page) => own::Rx::Ended(page),
            other => other,
        };
        if let own::Tx::Home(page) = &mut wire.tx {
            page.mark(0..0);
        }
    }
}
