use crate::{
    conn::{
        self, life,
        seat::{self, pick},
    },
    io::{self, tcp},
    worker,
};
use dope::{queue, timer};
use dope_sys::ring;
use o3::proof::outcome;
use std::{mem, ops};

/// how many rows leave their memory to the next
const BLANK: usize = 64;
/// the most that a row reads beside an answer that waits
const BESIDE: usize = 1 << 20;

pub struct Windows<'d, P: io::Protocol<'d>, N, const W: usize> {
    pub(crate) lane: pick::Lane<'d, N, P, W>,
    pub(super) wave: queue::Wave<'d, pick::Fast<N, P>, P::Load>,
}

type Leases<'d, N, P> = (
    queue::Lease<'d, seat::Lent<N, P>>,
    queue::Lease<'d, conn::Slow<N>>,
    queue::Lease<'d, pick::Fast<N, P>>,
);

impl<'d, P: io::Protocol<'d>, N: worker::Nat, const W: usize> Windows<'d, P, N, W> {
    pub(crate) fn new<K: ring::raw::Kernel>(
        [come, gone]: &'d mut [queue::Room; 2],
        (pages, slow, fast): Leases<'d, N, P>,
        waiting: &'d mut [mem::MaybeUninit<pick::Cargo<'d, P::Load>>],
        loads: &'d mut [mem::MaybeUninit<queue::Load<P::Load>>],
        ring: &mut queue::Ring<'d, K>,
    ) -> Result<Self, conn::Miss> {
        use crate::conn::seat::{Stack, Tally};
        use dope::queue::Basin;
        let count = waiting.len();
        let basin = Basin::open(pages, come.bytes(), ring).map_err(conn::Miss::Pool)?;
        Ok(Self {
            lane: pick::Lane {
                tally: Tally::new(count),
                basin,
                slow: Stack::new(slow, waiting),
                blank: Vec::with_capacity(BLANK),
                told: true,
                most: W as u32,
            },
            wave: queue::Wave::new(fast, gone.bytes(), loads),
        })
    }

    /// stores what a turn left of its input; its answer comes back
    pub(super) fn left<'w, A: io::Pace>(
        place: &mut seat::Place<'_, 'd, P, Self>,
        said: Result<crate::keep::Said, io::Cause<P::Error>>,
        (page, taken, full): (
            <Self as seat::Turns<'d, P>>::Page,
            usize,
            pick::Full<'w, 'd, N, P>,
        ),
        protocol: &P,
    ) -> (seat::Next<P::Error>, Option<pick::Full<'w, 'd, N, P>>) {
        let owner = place.owner();
        let own = &mut place.block.guest.own;
        match page {
            Some(page) if matches!(&said, Ok(said) if said.pause.step != io::Step::Close) => {
                place.lane.join(own, page, taken, owner);
            }
            Some(page) => place.lane.basin.give(page),
            None => {
                if let Some(left) = &mut own.left {
                    left.came.take(taken);
                }
            }
        }
        place.lane.clear(own);
        let said = match said {
            Ok(said) => said,
            Err(error) => return (Err(error), None),
        };
        if said.pause.step == io::Step::Room && !own.is_out() {
            // it has more to say in the next pass, and a peer may answer the second send only
            owner.room(2 * P::TX);
            owner.widen();
        }
        let _due = place.block.guest.goes::<A, _>(said, protocol, owner.now);
        (Ok(Some(said.pause.step)), (!full.is_none()).then_some(full))
    }
}

impl<'d, P: io::Protocol<'d>, N: worker::Nat, const W: usize> seat::Seats<'d, P>
    for Windows<'d, P, N, W>
{
    const EAGER: bool = true;
    const LIMIT: usize = W;
    type Field = seat::Lent<N, P>;
    type Wire = pick::Rx;
    type Own = pick::Busy<P::Load>;
    type Lane = pick::Lane<'d, N, P, W>;
    type Wave = queue::Wave<'d, pick::Fast<N, P>, P::Load>;

    fn once(&mut self) {
        self.lane.basin.once();
    }

    fn handed(&mut self, handed: &queue::Handed<'_, 'd>) {
        self.wave.handed(handed);
    }

    fn is_ready(&self) -> bool {
        self.lane.told && self.wave.is_ready()
    }

    fn ready<K: ring::raw::Kernel>(
        &mut self,
        ring: &mut queue::Ring<'d, K>,
    ) -> Result<(), outcome::Dry> {
        use dope::queue::Zero;
        if self.wave.is_full()
            && let Some(handed) = ring.batch::<Zero>().hand()
        {
            self.wave.handed(&handed);
        }
        if self.is_ready() {
            Ok(())
        } else {
            Err(outcome::Dry)
        }
    }

    fn is_told(&self) -> bool {
        self.lane.told
    }

    fn check<K: ring::raw::Kernel>(&mut self, ring: &queue::Ring<'d, K>) {
        self.lane.told = ring.is_told();
    }

    fn publish(&mut self) {
        self.lane.basin.publish(self.lane.most);
    }

    fn laid(&self) -> u32 {
        self.lane.basin.out()
    }

    fn lays(&mut self, most: u32) {
        self.lane.most = most;
        self.lane.basin.lay(most);
    }

    fn ask(
        &mut self,
        (row, slot): (u32, queue::Slot<'d>),
        rx: &mut pick::Rx,
        kept: usize,
        slots: queue::Slots<'_, 'd, queue::One>,
    ) {
        if let pick::Rx::Soon(next) = *rx {
            *rx = if kept < P::RX {
                let most = (P::RX - kept) as u32;
                pick::Rx::Away(self.lane.basin.pick(slots, slot, row, next, most).0)
            } else {
                pick::Rx::Idle(next)
            };
        }
    }

    fn make(&mut self, _: u32) -> pick::Rx {
        pick::Rx::Ended
    }

    fn parts(&mut self) -> (&mut Self::Lane, &mut Self::Wave) {
        (&mut self.lane, &mut self.wave)
    }
}

impl<'d, P: io::Protocol<'d>, N: worker::Nat, const W: usize> seat::Wires<'d, P>
    for Windows<'d, P, N, W>
{
    fn open(rx: &mut pick::Rx, lane: &mut Self::Lane, row: u32) {
        use dope::queue::Next;
        *rx = pick::Rx::Soon(Next::Now);
        lane.tally.line.had(row, false);
    }

    fn is_up(rx: &pick::Rx) -> bool {
        matches!(rx, pick::Rx::Away(_) | pick::Rx::Soon(_))
    }

    fn stop(rx: &mut pick::Rx) {
        if let pick::Rx::Soon(next) = *rx {
            *rx = pick::Rx::Idle(next);
        }
    }

    fn arm<'q, const DRAIN: bool, K: conn::Kind<'d, Protocol = P>, C: queue::More>(
        rx: &mut pick::Rx,
        lane: &mut Self::Lane,
        (row, _): (u32, queue::Slot<'d>),
        kept: usize,
        slots: queue::Slots<'q, 'd, C>,
    ) -> queue::Slots<'q, 'd, C::Less> {
        lane.wants(rx, row, kept);
        slots.skip()
    }

    fn answer<'s>(_: &'s mut pick::Rx, own: &'s mut Self::Own) -> Option<&'s mut io::Step> {
        own.answer()
    }

    fn can_hear<D: life::Door<'d, P>>(rx: &pick::Rx) -> bool {
        Self::is_up(rx)
    }

    fn is_ended<D: life::Door<'d, P>>(rx: &pick::Rx) -> bool {
        matches!(rx, pick::Rx::Ended)
    }

    fn is_out(_: &pick::Rx, own: &Self::Own) -> bool {
        own.is_out()
    }

    fn is_away(rx: &pick::Rx, own: &Self::Own) -> bool {
        Self::is_up(rx) || own.is_out()
    }
}

impl<'d, P: io::Protocol<'d>, N: worker::Nat, const W: usize> seat::Turns<'d, P>
    for Windows<'d, P, N, W>
{
    type Page = Option<queue::Window<'d, seat::Lent<N, P>>>;
    type Land<'q> = pick::Land<'q, 'd, N, P>;
    type Said<'w>
        = Option<pick::Full<'w, 'd, N, P>>
    where
        Self: 'w;

    fn is_still(own: &Self::Own) -> bool {
        own.is_still()
    }

    fn is_lost(own: &Self::Own) -> bool {
        own.lost
    }

    fn kept(own: &Self::Own) -> usize {
        own.kept()
    }

    fn held(own: &Self::Own, purse: &conn::Ranks<'d>) -> usize {
        let kept = own.kept();
        // a kernel full of unread bytes refuses its peer's packets, the word that the answer has come among them
        let is_deaf = kept >= P::RX && own.is_out();
        if is_deaf && kept < BESIDE && purse.choice().can_grow(P::RX as u32) {
            0
        } else {
            kept
        }
    }

    fn can_take(own: &Self::Own) -> bool {
        !own.wait && !own.lost
    }

    fn owe(place: &mut seat::Place<'_, 'd, P, Self>, step: io::Step) -> ops::ControlFlow<()> {
        place.block.guest.own.gone = Some(step);
        ops::ControlFlow::Continue(())
    }

    fn owed(place: &mut seat::Place<'_, 'd, P, Self>) -> Option<io::Step> {
        place.block.guest.own.gone.take()
    }

    fn can_go(place: &seat::Place<'_, 'd, P, Self>, step: io::Step) -> bool {
        use crate::io::tcp::Fin;
        if !matches!(place.fin, Fin::Open) {
            return true;
        }
        match step {
            io::Step::Rest | io::Step::Read => {
                matches!(place.wire, pick::Rx::Ended) || place.block.guest.own.kept() >= P::RX
            }
            io::Step::Wait | io::Step::Spent => false,
            io::Step::Room | io::Step::Stuck | io::Step::Close => true,
        }
    }

    #[inline(always)]
    fn land<'q, K: conn::Kind<'d, Protocol = P>>(
        place: &mut seat::Place<'_, 'd, P, Self>,
        wave: &mut Self::Wave,
        land: Self::Land<'_>,
        ending: bool,
        _: timer::Tick,
        slots: queue::Slots<'q, 'd, queue::Two>,
    ) -> Result<(seat::Landed, Self::Page, queue::Slots<'q, 'd, queue::Two>), seat::Stay> {
        match land {
            pick::Land::Came(came) => pick::Land::came(place, came, ending, slots),
            pick::Land::Over(end) => pick::Land::over(place, end, ending, slots),
            pick::Land::Short(short) => pick::Land::short(place, wave, short, ending, slots),
            pick::Land::Haul(landing) => pick::Land::haul(place, landing, ending, slots),
            pick::Land::Shut(result) => Ok((seat::Landed::Shut(result), None, slots)),
            pick::Land::Left(left) => Ok((seat::Landed::Left(left), None, slots)),
        }
    }

    fn hold(place: &mut seat::Place<'_, 'd, P, Self>, page: Self::Page, _: timer::Tick) {
        if let Some(page) = page {
            let owner = place.owner();
            place.lane.join(&mut place.block.guest.own, page, 0, owner);
        }
    }

    fn run<'w, A: io::Pace>(
        place: &mut seat::Place<'_, 'd, P, Self>,
        wave: &'w mut Self::Wave,
        mut page: Self::Page,
        mut site: seat::Site<'_, 'd, P>,
    ) -> (seat::Next<P::Error>, Self::Said<'w>)
    where
        Self: 'w,
    {
        use crate::{
            conn::Owner,
            io::{Input, Seen},
        };
        use dope::queue::Full;
        use o3::store::slot::Lodge;
        let Some(mut berth) = wave.berth() else {
            Self::hold(place, page, site.shared.now);
            return (Ok(None), None);
        };
        let owner @ Owner { purse, row, now } = place.owner();
        let own = &mut place.block.guest.own;
        own.gone = None;
        if let Some(mut window) = page.take() {
            match place.lane.whole(own, &mut window) {
                Ok(()) => page = Some(window),
                Err(Full) => place.lane.join(own, window, 0, owner),
            }
        }
        let Lodge { guest, keep } = &mut *place.block;
        let landed = match &guest.own.left {
            Some(left) if page.is_none() => left.came.at,
            _ => None,
        };
        let is_busy = guest.own.is_out();
        // what it says beside an earlier send has to be kept
        let loan = match &guest.own.left {
            Some(left) if is_busy => {
                let size = left.tx.left(P::TX) - left.behind.len();
                purse.lend(row, size as u32, now)
            }
            _ => None,
        };
        let most = if is_busy {
            use crate::conn::Loan;
            loan.as_ref().map_or(0, Loan::size) as usize
        } else {
            owner.most()
        };
        let past = tcp::Held {
            busy: is_busy,
            from: 0,
            fin: &mut *place.fin,
            out: berth.space().most(most),
        };
        // more than a turn takes, if it has read on beside an answer that waited
        let is_more = page.is_none() && guest.own.kept() > P::RX;
        let bytes: &mut [u8] = match (&mut page, &mut guest.own.left) {
            (Some(page), _) => page.as_mut(),
            (None, Some(left)) if is_more => &mut left.came.text.as_mut()[..P::RX],
            (None, Some(left)) => left.came.text.as_mut(),
            (None, None) => &mut [],
        };
        let seen = Seen {
            now,
            landed,
            // said with the last byte, not before
            ended: matches!(place.wire, pick::Rx::Ended) && !is_more,
            part: 0,
            row,
            pass: site.shared,
        };
        let come = (seen, Input::new(bytes, 0));
        let message = (&mut guest.message, keep);
        let (mut said, taken, load) = site.turn::<A, _>(message, come, past);
        if is_more
            && taken != 0
            && let Ok(said) = &mut said
            && match said.pause.step {
                io::Step::Rest | io::Step::Read => true,
                io::Step::Wait => site.protocol.is_duplex(),
                _ => false,
            }
        {
            said.pause.step = io::Step::Spent;
        }
        let bytes = (page, taken as usize, pick::Full { berth, load });
        let (step, full) = Self::left::<A>(place, said, bytes, site.protocol);
        if !is_busy {
            return (step, full);
        }
        if let (Some(full), Some(loan)) = (full, loan)
            && let Some(left) = &mut place.block.guest.own.left
        {
            left.behind.add(loan, full.berth.as_ref());
        }
        (step, None)
    }

    #[inline(always)]
    fn send<'q, C: queue::More>(
        place: &mut seat::Place<'_, 'd, P, Self>,
        said: Self::Said<'_>,
        step: io::Step,
        slots: queue::Slots<'q, 'd, C>,
    ) -> seat::Fly<queue::Slots<'q, 'd, C>, queue::Slots<'q, 'd, C::Less>> {
        let Some(mut full) = said else {
            return match place.block.guest.own.answer() {
                Some(answer) => {
                    *answer = step;
                    seat::Fly::Old(slots.skip())
                }
                None => seat::Fly::None(slots),
            };
        };
        let tally = &mut place.lane.tally;
        tally.said = tally.said.wrapping_add(full.size());
        let at = (place.row, place.slot);
        match full.send(at, slots, place.pass) {
            Ok((_, slots)) => seat::Fly::Gone(slots),
            Err((full, slots)) => {
                let owner = place.owner();
                let mut text = conn::Kept::new();
                text.put(owner, full.berth.as_ref());
                let left = (text, full.load);
                let own = &mut place.block.guest.own;
                seat::Fly::New(
                    place
                        .lane
                        .trail(own, (place.slot, owner), left, step, slots),
                )
            }
        }
    }

    fn drain(place: &mut seat::Place<'_, 'd, P, Self>) {
        let own = &mut place.block.guest.own;
        if let Some(left) = &mut own.left {
            left.came = Default::default();
            place.lane.clear(own);
        }
    }

    fn lose(place: &mut seat::Place<'_, 'd, P, Self>) {
        let own = &mut place.block.guest.own;
        own.lost = true;
        if matches!(place.wire, pick::Rx::Soon(_) | pick::Rx::Idle(_)) {
            *place.wire = pick::Rx::Ended;
        }
        if let Some(left) = &mut own.left {
            left.behind = conn::Kept::new();
            place.lane.clear(own);
        }
    }
}
