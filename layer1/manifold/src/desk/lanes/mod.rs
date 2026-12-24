use crate::{desk, log};
use dope::{random, timer, wake};
use dope_sys::socket::addr;
use o3::{
    data::{line, set},
    proof::range,
};
use std::num;

mod count;
mod crew;
mod crews;
mod crowd;
mod crowds;
mod delay;
mod peer;
mod share;
mod slots;
mod stand;
mod wants;

pub(crate) use count::Count;
pub(crate) use crew::{Crew, Pin, Rx, Window};
pub(crate) use crews::Crews;
pub(crate) use crowd::{Crowd, Quit, Quota};
pub(crate) use crowds::{Crowds, Need};
pub(crate) use delay::Delay;
pub(crate) use peer::{Life, Loss, Peer};
pub(crate) use share::{Share, Sure};
pub(crate) use slots::{Bits, Free, Slots};
pub(crate) use stand::Stand;
pub(crate) use wants::Wants;

/// the number of a lane in a group of fixed or limited count
pub(crate) type Number = range::Fitted<num::NonZeroU8, range::Degree<{ desk::LANES as usize }>>;

pub(crate) type Numbers = set::Bitset<8, { desk::LANES as usize }>;

/// the first `count` numbers
pub(crate) fn numbers(count: u32) -> Numbers {
    match range::Fitted::try_new(count) {
        Ok(n) => Numbers::prefix(n),
        Err(_) => Numbers::ALL,
    }
}

/// the lanes, their crowds, and the work of both
pub(crate) struct Lanes<'d, U: desk::Pool> {
    pub(crate) crews: Crews<'d, U>,
    pub(crate) crowds: Crowds<'d, U>,
    pub(crate) wants: Wants<'d, U>,
}

/// what follows from the loss of a lane
pub(crate) struct End<'d, U: desk::Pool> {
    pub(crate) crowd: line::Key<Crowd<'d, U>>,
    /// a line that nobody can answer any more
    pub(crate) drains: Option<line::Key<Stand<'d, U>>>,
    pub(crate) is_short: bool,
}

/// changes that touch a crowd together with a lane or a line
impl<'d, U: desk::Pool> Lanes<'d, U> {
    pub(crate) fn new(groups: usize, salt: random::Salt) -> Self {
        let mut crews = Crews::BLANK;
        let mut crowds = Crowds::new(salt);
        for _ in 0..groups {
            let line = crews.line();
            let at = crowds.add(line);
            let stand = &mut crews.stands[line];
            stand.crowd = Some(at);
            stand.need = crowds.rows[at].need();
        }
        Self {
            crews,
            crowds,
            wants: Wants::BLANK,
        }
    }

    /// a line grew or shrank by one, `longer` is the larger length
    #[inline(always)]
    pub(crate) fn moved(
        &mut self,
        line: line::Key<Stand<'d, U>>,
        longer: u32,
        need: u32,
        crowd: Option<line::Key<Crowd<'d, U>>>,
    ) {
        if longer == 1 {
            self.crews.ready(line, &mut self.wants);
        }
        if longer == need
            && let Some(at) = crowd
        {
            self.short(at);
        }
    }

    /// a line shrank by more than one
    pub(crate) fn waiting(&mut self, line: line::Key<Stand<'d, U>>) {
        self.crews.ready(line, &mut self.wants);
        if !U::WARM
            && let Some(at) = self.crews.stands[line].crowd
        {
            self.short(at);
        }
    }

    /// lists the crowd if it needs one more lane, else unlists it
    pub(crate) fn short(&mut self, at: line::Key<Crowd<'d, U>>) {
        let crowd = &self.crowds.rows[at];
        let (need, stands) = (crowd.need(), crowd.quota.is_always());
        let stand = &mut self.crews.stands[crowd.stand];
        stand.need = need;
        let short = &mut self.wants.call().short;
        if stand.asks.len() < need {
            short.remove(&mut self.crowds.rows, at);
        } else if stands {
            short.push_front(&mut self.crowds.rows, at);
        } else {
            short.push_back(&mut self.crowds.rows, at);
        }
    }

    /// sets the state of a lane and counts it in its crowd
    fn live(&mut self, lane: line::Key<Crew<'d, U>>, life: Life) -> Life {
        use std::mem::replace;
        let crew = &mut self.crews.rows[lane];
        let is_kept = crew.is_kept();
        let was = replace(&mut crew.peer.life, life);
        let lanes = &mut self.crowds.rows[crew.peer.group.at].lanes;
        lanes.leave(was, is_kept);
        lanes.enter(life, is_kept);
        was
    }

    /// sets the owner of a lane and counts it in its crowd
    pub(crate) fn hand(&mut self, lane: line::Key<Crew<'d, U>>, pin: Pin<'d, U>) {
        let crew = &mut self.crews.rows[lane];
        let (life, was, at) = (crew.peer.life, crew.is_kept(), crew.peer.group.at);
        crew.pin = pin;
        let is = crew.is_kept();
        if was != is && life.is_counted() {
            let lanes = &mut self.crowds.rows[at].lanes;
            lanes.leave(life, was);
            lanes.enter(life, is);
            self.short(at);
        }
    }

    /// puts a lane with room into its line
    pub(crate) fn park(&mut self, lane: line::Key<Crew<'d, U>>) {
        if self.crews.rows.linked::<0>(lane).is_some() {
            return;
        }
        let crew = &self.crews.rows[lane];
        let line = crew.line();
        let is_late = matches!(crew.pin, Pin::Late);
        let stand = &mut self.crews.stands[line];
        if U::LEAN {
            stand.lanes.push_front(&mut self.crews.rows, lane);
        } else {
            stand.lanes.push_back(&mut self.crews.rows, lane);
        }
        self.crews.ready(line, &mut self.wants);
        if is_late {
            self.hand(lane, Pin::Free(Share::NONE));
        }
    }

    /// the asker that kept the lane has left: the line it had
    pub(crate) fn left(
        &mut self,
        lane: line::Key<Crew<'d, U>>,
        why: U::Pin,
    ) -> line::Key<Stand<'d, U>> {
        let crew = &mut self.crews.rows[lane];
        crew.pin = Pin::Left(why);
        let line = crew.line();
        if crew.peer.life == Life::Last {
            let is_idle = crew.free.is_full();
            self.live(lane, Life::Gone);
            self.crews.unlink(lane, &mut self.wants);
            if is_idle {
                self.wants.call().over.push_back(&mut self.crews.rows, lane);
            }
        }
        line
    }

    /// sets the peers and closes the lanes of removed ones, except kept lanes
    pub(crate) fn aim(
        &mut self,
        group: desk::Group<'d, U>,
        peers: &[addr::Internet],
        hint: Option<wake::Wake<'d>>,
    ) -> desk::Change {
        self.crews.stands[group.stand].void = None;
        let crowd = &mut self.crowds.rows[group.at];
        let (moves, change) = crowd.aim(peers, hint);
        if crowd.lanes.sum() != 0 {
            for number in 0.. {
                let Some(lane) = self.crews.rows.key(number) else {
                    break;
                };
                let crew = &mut self.crews.rows[lane];
                if crew.peer.group.at != group.at || !crew.peer.life.is_counted() {
                    continue;
                }
                if let Some(new) = moves[crew.peer.target as usize] {
                    crew.peer.target = new;
                } else if matches!(crew.pin, Pin::Held(..)) {
                    self.live(lane, Life::Last);
                } else {
                    let (arrived, is_idle) = (crew.peer.arrived, crew.free.is_full());
                    self.live(lane, Life::Gone);
                    self.crews.unlink(lane, &mut self.wants);
                    let lists = self.wants.call();
                    if !arrived {
                        lists.cut.push_back(&mut self.crews.rows, lane);
                    } else if is_idle {
                        lists.over.push_back(&mut self.crews.rows, lane);
                    }
                }
            }
        }
        self.short(group.at);
        change
    }

    /// dials `lane`: the address and the time limit of the connect
    pub(crate) fn dial(
        &mut self,
        lane: u32,
        need: Need<'d, U>,
        now: timer::Tick,
    ) -> (addr::Internet, timer::Span) {
        let Need {
            group: at,
            target,
            number,
        } = need;
        let lane = self.crews.key(lane);
        let crowd = &mut self.crowds.rows[at];
        let peer = &mut self.crews.rows[lane].peer;
        peer.group = desk::Group {
            at,
            stand: crowd.stand,
        };
        peer.target = target;
        peer.begun = Some(now);
        peer.arrived = false;
        if let Some((first, rest)) = number {
            crowd.quota = crowd.quota.with(rest);
            peer.number = Some(first);
        }
        let dialled = crowd.dial(target, now);
        self.live(lane, Life::Dial);
        self.short(at);
        let short = &mut self.wants.call().short;
        if !self.crowds.rows[at].quota.is_always()
            && short.remove(&mut self.crowds.rows, at).is_some()
        {
            short.push_back(&mut self.crowds.rows, at);
        }
        dialled
    }

    /// connected; an error if it was cut meanwhile
    pub(crate) fn come(&mut self, lane: u32) -> Result<(), Loss> {
        let lane = self.crews.key(lane);
        let peer = &mut self.crews.rows[lane].peer;
        if peer.life != Life::Gone {
            peer.arrived = true;
            return Ok(());
        }
        let at = peer.group.at;
        self.live(lane, Life::Free);
        self.wants.call().cut.remove(&mut self.crews.rows, lane);
        let loss = self.release(lane, Loss::Given);
        self.short(at);
        Err(loss)
    }

    /// the first answer of a lane: it is up
    #[cold]
    pub(crate) fn proven(&mut self, lane: line::Key<Crew<'d, U>>) {
        self.live(lane, Life::Up);
        let peer = &self.crews.rows[lane].peer;
        let at = peer.group.at;
        if let Some(address) = self.crowds.rows[at].up(peer) {
            self.wants.call().healed.push(address);
        }
        if !U::WARM || U::WHOLE {
            self.short(at);
        }
    }

    /// a lost lane, with `open` questions waiting for it
    pub(crate) fn lose<L: log::Log>(
        &mut self,
        lane: line::Key<Crew<'d, U>>,
        fault: U::Fault,
        (loss, open): (Loss, usize),
        now: timer::Tick,
    ) -> End<'d, U> {
        let is_busy = !self.crews.rows[lane].free.is_full();
        let life = self.live(lane, Life::Free);
        let is_ours = open == 0 && is_busy && loss == Loss::Over;
        let loss = self.release(lane, if is_ours { Loss::Given } else { loss });
        let peer = &self.crews.rows[lane].peer;
        let at = peer.group.at;
        if life == Life::Gone {
            let lists = self.wants.call();
            let list = if peer.arrived {
                &mut lists.over
            } else {
                &mut lists.cut
            };
            list.remove(&mut self.crews.rows, lane);
        } else {
            if life.is_counted() {
                let Crowds { rows, salt } = &mut self.crowds;
                rows[at].lose::<L>(peer, (life, loss, open), fault, salt, now);
            }
            self.crews.unlink(lane, &mut self.wants);
        }
        let crowd = &self.crowds.rows[at];
        let denied = life == Life::Dial && loss == Loss::Denied;
        let is_dry = life.is_counted()
            && crowd.lanes.sum() == 0
            && !self.crews.stands[crowd.stand].asks.is_empty()
            && (crowd.eligible(now).is_none() || denied && crowd.is_down());
        End {
            crowd: at,
            drains: is_dry.then_some(crowd.stand),
            is_short: U::WHOLE
                || U::LEAN
                || crowd.quota.free().is_some()
                || (!U::WARM && life == Life::Dial),
        }
    }

    /// passes its number on; a lane that was told to close is no loss
    fn release(&mut self, lane: line::Key<Crew<'d, U>>, loss: Loss) -> Loss {
        let peer = &mut self.crews.rows[lane].peer;
        let at = peer.group.at;
        if let Some(n) = peer.number.take()
            && let quota = &mut self.crowds.rows[at].quota
            && let Some(free) = quota.free()
        {
            let free = self.crews.give(at, free.union(Numbers::one(n)));
            *quota = quota.with(free);
        }
        let crowd = &mut self.crowds.rows[at];
        if U::WARM && crowd.quit == Some(Quit::Lane(lane.number())) {
            crowd.quit = Some(Quit::Wait);
            Loss::Given
        } else {
            loss
        }
    }

    /// cuts the fixed counts down to the rows there are
    pub(crate) fn fit<L: log::Log>(&mut self, rows: u32) {
        let mut total = 0u64;
        for number in 0.. {
            let Some(at) = self.crowds.rows.key(number) else {
                break;
            };
            let crowd = &mut self.crowds.rows[at];
            if let Quota::Always(free) = crowd.quota {
                let left = u64::from(rows).saturating_sub(total);
                total += u64::from(free.count().get());
                if total > u64::from(rows) {
                    crowd.quota = Quota::Always(numbers(left as u32));
                    self.short(at);
                }
            }
        }
        if total > u64::from(rows) {
            L::warn(format_args!("{total} lanes requested for {rows} rows"));
        }
    }

    /// an idle lane to close for a crowd that has none
    pub(crate) fn spare(&self, now: timer::Tick) -> Option<u32> {
        let Self {
            crews,
            crowds,
            wants,
        } = self;
        let mut short = wants.as_ref().short.iter(&crowds.rows);
        short.find(|(_at, crowd)| {
            let is_dry =
                crowd.lanes.free() == 0 && (!U::WARM || !crews.stands[crowd.stand].asks.is_empty());
            (crowd.quota.is_always() || is_dry) && crowd.eligible(now).is_some()
        })?;
        let mut rows = crews.rows.iter();
        let (lane, _) = rows.find(|&(lane, crew)| {
            crews.rows.linked::<0>(lane).is_some()
                && !crowds.rows[crew.peer.group.at].quota.is_always()
                && crew.peer.life != Life::Gone
                && crew.free.is_full()
                && crew.window.rx.is_none()
                && matches!(crew.pin, Pin::Free(_))
                && crews.stands[crew.line()].asks.is_empty()
        })?;
        Some(lane.number())
    }
}
