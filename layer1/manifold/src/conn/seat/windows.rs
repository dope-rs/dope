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
use std::mem;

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
        use crate::conn::seat::Stack;
        use dope::queue::Basin;
        use std::collections::VecDeque;
        let count = waiting.len();
        let basin = Basin::open(pages, come.bytes(), ring).map_err(conn::Miss::Pool)?;
        Ok(Self {
            lane: pick::Lane {
                growth: 0,
                basin,
                slow: Stack::new(slow, waiting),
                line: pick::Line::new(count),
                after: VecDeque::with_capacity(count),
                told: true,
            },
            wave: queue::Wave::new(fast, gone.bytes(), loads),
        })
    }

    /// stores what a turn left over
    pub(super) fn left<'w, A: io::Pace>(
        place: &mut seat::Place<'_, 'd, P, Self>,
        said: Result<io::Said<io::Apart>, io::Cause<P::Error>>,
        (page, taken, full): (
            <Self as seat::Turns<'d, P>>::Page,
            usize,
            pick::Full<'w, 'd, N, P>,
        ),
        (protocol, now): (&P, timer::Tick),
    ) -> (seat::Next<P::Error>, Option<pick::Full<'w, 'd, N, P>>) {
        match page {
            Some(page) if matches!(&said, Ok(said) if said.step() != io::Step::Close) => {
                place
                    .lane
                    .join(&mut place.block.guest.own, page, taken, now);
            }
            Some(page) => place.lane.basin.give(page),
            None => {
                if let Some(left) = &mut place.block.guest.own.left {
                    left.came.take(taken);
                }
            }
        }
        place.block.guest.own.clear();
        let said = match said {
            Ok(said) => said,
            Err(error) => return (Err(error), None),
        };
        let full = match &mut place.block.guest.own.left {
            _ if full.is_none() => None,
            Some(left) if left.tx.is_out() => {
                let bytes = full.berth.as_ref();
                place.lane.growth += bytes.len() as u64;
                left.behind.reserve_exact(bytes.len());
                left.behind.extend_from_slice(bytes);
                None
            }
            _ => Some(full),
        };
        let _due = place.block.guest.goes::<A, _>(&said, protocol, now);
        (Ok(Some(said.step())), full)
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

    fn growth(&mut self) -> &mut u64 {
        &mut self.lane.growth
    }

    fn grown(lane: &mut Self::Lane) -> &mut u64 {
        &mut lane.growth
    }

    fn once(&mut self) {
        self.lane.basin.once();
    }

    fn is_full(&self) -> bool {
        self.wave.is_full()
    }

    fn handed(&mut self, handed: &queue::Handed<'_, 'd>) {
        self.wave.handed(handed);
    }

    fn is_ready(&self) -> bool {
        self.lane.told && self.wave.is_ready()
    }

    fn is_told(&self) -> bool {
        self.lane.told
    }

    fn is_awake(&self) -> bool {
        !self.lane.line.is_empty() || !self.lane.after.is_empty()
    }

    fn check<K: ring::raw::Kernel>(&mut self, ring: &queue::Ring<'d, K>) {
        self.lane.told = ring.is_told();
    }

    fn publish(&mut self) {
        self.lane.line.over();
        self.lane.basin.publish();
    }

    fn front(&self) -> Option<(u32, life::Spoke)> {
        self.lane.after.front().copied()
    }

    fn pop(&mut self) {
        pick::Line::first(&mut self.lane.after);
    }

    fn next(&mut self, left: &mut usize) -> Option<u32> {
        self.lane.line.next(left)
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
                // counts all that may arrive, wherever it is kept: the last window may exceed `most`
                self.lane.growth += u64::from(most) + P::RX as u64;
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
    fn open(rx: &mut pick::Rx) {
        use dope::queue::Next;
        *rx = pick::Rx::Idle(Next::Now);
    }

    fn is_up(rx: &pick::Rx) -> bool {
        matches!(rx, pick::Rx::Away(_) | pick::Rx::Soon(_))
    }

    fn stop(rx: &mut pick::Rx) {
        if let pick::Rx::Soon(next) = *rx {
            *rx = pick::Rx::Idle(next);
        }
    }

    fn arm<'q, const DRAIN: bool, D: life::Door<'d, P>, C: queue::More>(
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

    fn follow(
        place: &mut seat::Place<'_, 'd, P, Self>,
        step: io::Step,
        (word, now): (life::Spoke, life::Spoke),
    ) {
        place.block.guest.own.gone = Some(step);
        place.lane.follow(place.row, word, now);
    }

    fn again(place: &mut seat::Place<'_, 'd, P, Self>, word: life::Spoke) {
        place.block.guest.own.gone = Some(io::Step::Again(io::Why::Room));
        place.lane.after.push_front((place.row, word));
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
            io::Step::Wait | io::Step::Again(io::Why::Spent) => false,
            io::Step::Close | io::Step::Again(_) => true,
        }
    }

    fn gone(place: &mut seat::Place<'_, 'd, P, Self>) -> Option<io::Step> {
        place.block.guest.own.gone.take()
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
        }
    }

    fn hold(place: &mut seat::Place<'_, 'd, P, Self>, page: Self::Page, now: timer::Tick) {
        if let Some(page) = page {
            place.lane.join(&mut place.block.guest.own, page, 0, now);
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
        use crate::io::tcp::Tcp;
        use o3::store::slot::Lodge;
        let Some(mut berth) = wave.berth() else {
            Self::hold(place, page, site.shared.now);
            return (Ok(None), None);
        };
        place.block.guest.own.gone = None;
        if let Some(left) = &mut place.block.guest.own.left
            && !left.came.rest.as_ref().is_empty()
            && let Some(mut window) = page.take()
        {
            let came = left.came.rest.as_ref();
            if came.len() <= window.as_ref().len()
                && place.lane.basin.behind(&mut window, came).is_ok()
            {
                left.came = pick::Came::default();
                page = Some(window);
            } else {
                place
                    .lane
                    .join(&mut place.block.guest.own, window, 0, site.shared.now);
            }
        }
        let Lodge { guest, keep } = &mut *place.block;
        let landed = match &guest.own.left {
            Some(left) if page.is_none() => left.came.at,
            _ => None,
        };
        let (is_busy, left, came): (_, _, &mut [u8]) = match &mut guest.own.left {
            Some(left) => {
                let room = left.tx.left(P::TX) - left.behind.len();
                (left.tx.is_out(), room, left.came.rest.as_mut())
            }
            None => (false, P::TX, &mut []),
        };
        let past = tcp::Held {
            at: 0,
            landed,
            ended: matches!(place.wire, pick::Rx::Ended),
            busy: is_busy,
            from: 0,
            fin: &mut *place.fin,
            out: berth.space().most(left),
        };
        let input = match &mut page {
            Some(page) => page.as_mut(),
            None => came,
        };
        let mut both = Tcp::new::<A>(past, input, (site.shared, place.row));
        let message = (&mut guest.message, keep);
        let said = site.turn(message, &mut place.lane.growth, &mut both);
        let (taken, load) = (both.taken as usize, both.load);
        let bytes = (page, taken, pick::Full { berth, load });
        Self::left::<A>(place, said, bytes, (site.protocol, site.shared.now))
    }

    #[inline(always)]
    fn send<'q, C: queue::More>(
        place: &mut seat::Place<'_, 'd, P, Self>,
        said: Self::Said<'_>,
        step: io::Step,
        slots: queue::Slots<'q, 'd, C>,
    ) -> seat::Fly<queue::Slots<'q, 'd, C>, queue::Slots<'q, 'd, C::Less>> {
        let Some(full) = said else {
            return match place.block.guest.own.answer() {
                Some(answer) => {
                    *answer = step;
                    seat::Fly::Old(slots.skip())
                }
                None => seat::Fly::None(slots),
            };
        };
        let at = (place.row, place.slot);
        match full.send(at, slots) {
            Ok((_, slots)) => seat::Fly::Gone(slots),
            Err((full, slots)) => {
                let bytes = full.berth.as_ref().to_vec();
                let left = (bytes, full.load);
                let own = &mut place.block.guest.own;
                seat::Fly::New(place.lane.trail(own, at, left, step, slots))
            }
        }
    }

    fn drain(own: &mut Self::Own) {
        if let Some(left) = &mut own.left {
            left.came = pick::Came::default();
        }
        own.clear();
    }

    fn lose(place: &mut seat::Place<'_, 'd, P, Self>) {
        place.block.guest.own.lost = true;
        if matches!(place.wire, pick::Rx::Soon(_) | pick::Rx::Idle(_)) {
            *place.wire = pick::Rx::Ended;
        }
        if let Some(left) = &mut place.block.guest.own.left {
            left.behind = Vec::new();
        }
        place.block.guest.own.clear();
    }
}
