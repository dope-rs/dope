use crate::{desk, io, log, worker};
use dope::{random, timer, wake};
use dope_sys::kernel;
use o3::{data::line, proof::region};
use std::{fmt, mem};

pub(crate) mod asks;
mod busy;
mod dial;
pub mod disk;
mod group;
mod idle;
mod lane;
pub(crate) mod lanes;
mod miss;
mod note;
mod order;
mod outage;
mod pull;
mod retry;
mod tag;
mod wait;

pub use busy::Busy;
pub use dial::Dial;
pub use group::Group;
pub use idle::Idle;
pub use lane::Lane;
pub use miss::Miss;
pub use note::Note;
pub use order::Order;
pub use outage::Outage;
pub use pull::Pull;
pub use retry::Retry;
pub use tag::Tag;
pub use wait::Wait;

pub const PEERS: usize = 16;
pub const LANES: u32 = 64;
/// limit of a reply whose asker sets none
pub const REPLY: u32 = 16 << 20;

pub trait Pool {
    type Query;
    type Reply;
    type Fault: Copy + From<Miss> + fmt::Display;
    type Pin: Copy;
    type Own;
    const DEPTH: usize;
    const ENDLESS: bool;
    const MOST: u32;
    const UP: usize;
    const RETRY: desk::Retry;
    const WARM: bool;
    const WHOLE: bool = false;
    const LEAN: bool = false;
    /// whether its peers serve alike, and each lane goes to the next; else all go to the first that comes up
    const SPREAD: bool = false;

    fn most(_: &Self::Query) -> u32 {
        Self::MOST
    }

    fn sent(fault: Self::Fault) -> Self::Fault {
        fault
    }

    fn again(_: &mut Self::Query) {}
}

pub(crate) type Answer<U> = Result<<U as Pool>::Reply, <U as Pool>::Fault>;

pub trait Carry<'d, U: Pool>: io::Protocol<'d, Hold = Lane<'d, U>> {
    fn blame(cause: io::Cause<&Self::Error>) -> U::Fault;
}

pub trait Lend<'d, U: Pool, I = ()>: worker::Host {
    fn desk(&mut self) -> &mut Desk<'d, U>;
}

/// the state of a question, as its asker sees it
pub enum Look<'w, 's, 'd, U: Pool> {
    Idle(Idle<'w, 'd, U>),
    Busy(Busy<'w, 's, 'd, U>),
    /// the answer and its unread bytes
    Done(&'s Answer<U>, Busy<'w, 's, 'd, U>),
}

/// the next work of a lane
pub enum Next<'a, 'd, U: Pool> {
    Query(Pull<'a, 'd, U, ()>),
    /// the asker that kept the lane has left, with the reason it was kept
    Reset(U::Pin),
}

/// a question before a lane takes it
pub struct Ask<'a, U: Pool> {
    pub query: &'a U::Query,
    /// bytes that no lane has taken
    pub bytes: &'a [u8],
    /// no more bytes follow
    pub is_fin: bool,
}

/// what a new list of peers changed
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct Change {
    pub added: u32,
    pub kept: u32,
    pub retired: u32,
    /// peers beyond the `PEERS` of a group
    pub over: u32,
}

pub struct Desk<'d, U: Pool> {
    pub own: U::Own,
    pub(crate) asks: asks::Asks<'d, U>,
    pub(crate) lanes: lanes::Lanes<'d, U>,
}

impl<'d, U: Pool> Desk<'d, U> {
    const DEPTH: () = {
        assert!(U::DEPTH >= 1 && U::DEPTH <= 256);
        assert!(!U::ENDLESS || (U::DEPTH == 1 && U::MOST == 0));
    };

    pub fn open<P>(
        _: region::Sprout<'d, P>,
        groups: usize,
        salt: random::Salt,
        own: U::Own,
    ) -> (Self, Dial<'d, U>) {
        use std::marker::PhantomData;
        let () = Self::DEPTH;
        let desk = Self {
            own,
            asks: asks::Asks::new(),
            lanes: lanes::Lanes::new(groups, salt),
        };
        (
            desk,
            Dial {
                leaving: None,
                brand: PhantomData,
            },
        )
    }

    pub fn group(&self, at: usize) -> Option<Group<'d, U>> {
        let crowds = &self.lanes.crowds.rows;
        let at = crowds.key(u32::try_from(at).ok()?)?;
        Some(Group {
            at,
            stand: crowds[at].stand,
        })
    }

    /// queues a question for its group, or for the lane its asker keeps
    #[inline(always)]
    fn put(&mut self, idle: Idle<'_, 'd, U>, len: u32, wake: wake::Wake<'d>, query: U::Query) {
        use asks::Ends;
        let Self { asks, lanes, .. } = self;
        let at = idle.wait.at;
        let is_held = matches!(
            mem::replace(&mut idle.wait.mark, wait::Mark::Asked),
            wait::Mark::Held
        );
        let line = if is_held || idle.on.is_some() {
            if matches!(asks.places[at].state, asks::State::Done(_)) {
                // the lane broke: that error is read first
                return;
            }
            let kept = asks.kept(at, idle.on);
            kept.map(|lane| lanes.crews.rows[lane].own)
        } else {
            let named = idle.group.map(|group| group.stand);
            named.or_else(|| lanes.crews.first())
        };
        let Some(line) = line else {
            return asks.miss(at, wake, Miss::Lost.into());
        };
        let credit = if U::ENDLESS {
            u32::MAX
        } else {
            U::most(&query)
        };
        let row = &mut lanes.crews.stands[line];
        if let Some(fault) = row.void {
            return asks.miss(at, wake, fault);
        }
        let Some(place) = row.asks.push_back(&mut asks.places, at) else {
            kernel::raw::Native::invalid(format_args!("asked twice {}", at.number()))
        };
        let mut rare = place.rare.take();
        if row.crowd.is_some()
            && let Some(why) = idle.keep
        {
            asks.spares.lend(&mut rare).keep = Some(why);
        }
        *place = asks::Place {
            state: asks::State::Line(query, line),
            credit: credit.into(),
            ends: Ends {
                down: false,
                up: if idle.more {
                    asks::Up::Open
                } else {
                    asks::Up::Fin
                },
            },
            text: asks.sheet.keep(len),
            wake: Some(wake),
            rare,
            ..asks::Place::new()
        };
        let (longer, need, crowd) = (row.asks.len(), row.need, row.crowd);
        lanes.moved(line, longer, need, crowd);
    }

    /// takes a question out of its line into `state`
    #[inline(always)]
    fn pass(
        &mut self,
        (at, line): (
            line::Key<asks::Place<'d, U>>,
            line::Key<lanes::Stand<'d, U>>,
        ),
        state: asks::State<'d, U>,
    ) -> (U::Query, &mut asks::Place<'d, U>, &mut asks::Sheet<'d, U>) {
        let Self { asks, lanes, .. } = self;
        let row = &mut lanes.crews.stands[line];
        let place = row.asks.remove(&mut asks.places, at);
        let place = place.map(|place| (mem::replace(&mut place.state, state), place));
        let Some((asks::State::Line(query, _), place)) = place else {
            kernel::raw::Native::invalid(format_args!("line {}", at.number()))
        };
        let (longer, need, crowd) = (row.asks.len() + 1, row.need, row.crowd);
        lanes.moved(line, longer, need, crowd);
        (query, place, &mut asks.sheet)
    }

    /// the lane now belongs to this asker
    #[cold]
    fn keep(&mut self, lane: line::Key<lanes::Crew<'d, U>>, at: line::Key<asks::Place<'d, U>>) {
        use lanes::Share;
        let Some(rare) = &mut self.asks.places[at].rare else {
            return;
        };
        let Some(why) = rare.keep.take() else { return };
        rare.kept = Some((lane, why));
        let pin = lanes::Pin::Held(at, Share::NONE);
        self.lanes.hand(lane, pin);
    }

    /// ends an order; `is_said`: the lane itself answered, so it is up
    #[inline(always)]
    fn end(&mut self, at: line::Key<asks::Place<'d, U>>, answer: Answer<U>, is_said: bool) {
        use lanes::Crews;
        let Self { asks, lanes, .. } = self;
        let place = &mut asks.places[at];
        let Some((lane, number)) = place.over() else {
            kernel::raw::Native::invalid(format_args!("no order runs for {}", at.number()))
        };
        let Crews { rows, slots, .. } = &mut lanes.crews;
        let crew = &mut rows[lane];
        slots.back(lane.number(), &mut crew.free, number);
        let life = crew.peer.life;
        if U::UP != 0 {
            asks.sheet.free(&mut place.text);
        }
        if place.is_asked() {
            place.tell();
            let is_shown = answer.is_err() && place.shut().is_some();
            place.state = asks::State::Done(answer);
            if is_shown {
                lanes.crews.hide(lane, &mut lanes.wants);
            }
        } else {
            crew.left.remove(number);
            asks.rid(at);
        }
        match life {
            lanes::Life::Dial if is_said => lanes.proven(lane),
            lanes::Life::Gone if lanes.crews.rows[lane].free.is_full() => {
                let over = &mut lanes.wants.call().over;
                over.push_back(&mut lanes.crews.rows, lane);
            }
            _ => {}
        }
    }

    /// closes a window at the end of a turn and copies its unread bytes
    #[inline(never)]
    fn stow(&mut self, at: line::Key<asks::Place<'d, U>>) {
        let Self { asks, lanes, .. } = self;
        let asks::Place {
            here: Some(here),
            rare,
            ..
        } = &mut asks.places[at]
        else {
            return;
        };
        let len = here.len.get();
        if U::ENDLESS && len != 0 {
            return;
        }
        if len != 0 {
            let window = &lanes.crews.rows[here.lane].window;
            let heap = &mut asks.spares.lend(rare).heap;
            heap.put(window.bytes(here.at.get(), len));
        }
        if let Some(lane) = here.shut() {
            lanes.crews.hide(lane, &mut lanes.wants);
        }
    }

    /// covers what was copied aside; without room it goes, and the question fails
    fn owe(&mut self, at: line::Key<asks::Place<'d, U>>, seen: &io::Seen<'_, 'd>) {
        let place = &mut self.asks.places[at];
        let Some(rare) = &mut place.rare else { return };
        if rare.heap.owe(seen).is_err() {
            use asks::Heap;
            rare.heap = Heap::default();
            if !matches!(place.state, asks::State::Done(Err(_))) {
                self.cut(at, Miss::Full.into());
            }
        }
    }

    /// fails a question whose window is closed, while its order runs on
    #[cold]
    fn cut(&mut self, at: line::Key<asks::Place<'d, U>>, fault: U::Fault) {
        let Self { asks, lanes, .. } = self;
        asks.told(at);
        let place = &mut asks.places[at];
        // marks a place whose order runs on
        asks.spares.lend(&mut place.rare);
        if let Some(here) = &place.here
            && let Some(number) = here.number
        {
            lanes.crews.rows[here.lane].left.insert(number);
        }
        place.ends.up = asks::Up::Fin;
        place.finish(Err(fault));
    }

    /// frees the place; `is_gone`: the asker wants no more errors
    #[inline]
    fn clear(&mut self, spot: &mut wait::Spot<'d, U>, is_gone: bool) {
        let Self { asks, lanes, .. } = self;
        let place = &mut asks.places[spot.at];
        let is_over = matches!(place.state, asks::State::Done(_) | asks::State::Blank);
        if place.rare.is_some() || !is_over {
            return self.stop(spot, is_gone);
        }
        spot.mark = wait::Mark::Blank;
        place.state = asks::State::Blank;
        place.wake = None;
        if let Some(here) = place.here.take()
            && here.is_open.get()
        {
            lanes.crews.hide(here.lane, &mut lanes.wants);
        }
    }

    /// cancels a question in any state
    #[inline(never)]
    fn stop(&mut self, spot: &mut wait::Spot<'d, U>, is_gone: bool) {
        use asks::Rare;
        let Self { asks, lanes, .. } = self;
        let place = &mut asks.places[spot.at];
        spot.mark = wait::Mark::Blank;
        if let Some(lane) = place.shut() {
            lanes.crews.hide(lane, &mut lanes.wants);
        }
        let (rare, wake) = (place.rare.take(), place.wake.take());
        match mem::replace(&mut place.state, asks::State::Blank) {
            asks::State::Line(_, line) => {
                asks.sheet.free(&mut place.text);
                let row = &mut lanes.crews.stands[line];
                row.asks.remove(&mut asks.places, spot.at);
                let (longer, need, crowd) = (row.asks.len() + 1, row.need, row.crowd);
                lanes.moved(line, longer, need, crowd);
            }
            asks::State::Lane => {
                if let Some(here) = &place.here {
                    lanes.crews.is_left = true;
                    lanes.crews.rows[here.lane].went(here.number);
                }
                asks.leaves(spot);
            }
            asks::State::Done(_) if place.is_run() => asks.leaves(spot),
            asks::State::Done(_) | asks::State::Blank => {}
        }
        let Some(rare) = rare else { return };
        let Rare {
            kept, lost, heap, ..
        } = asks.spares.give(rare);
        if !heap.is_blank() {
            asks.shown.push(heap);
        }
        let place = &mut asks.places[spot.at];
        if let Some(fault) = lost.filter(|_fault| !is_gone) {
            place.wake = wake;
            place.finish(Err(fault));
            spot.mark = wait::Mark::Held;
        }
        if let Some((lane, _)) = kept {
            asks.spares.lend(&mut place.rare).kept = kept;
            place.wake = wake;
            if let lanes::Pin::Held(at, _) = &mut lanes.crews.rows[lane].pin {
                *at = spot.at;
            }
            spot.mark = wait::Mark::Held;
        }
    }

    /// gives a kept lane back
    fn leave(&mut self, at: line::Key<asks::Place<'d, U>>) {
        let rare = self.asks.places[at].rare.as_mut();
        if let Some((lane, why)) = rare.and_then(|rare| rare.kept.take()) {
            let crew = &mut self.lanes.crews.rows[lane];
            crew.pin = lanes::Pin::Left(why);
            let line = crew.line();
            if crew.peer.life == lanes::Life::Last {
                self.lanes.gone(lane);
            }
            self.drain(line, Miss::Lost.into());
        }
    }

    /// fails every question in this line
    fn drain(&mut self, line: line::Key<lanes::Stand<'d, U>>, fault: U::Fault) {
        let Self { asks, lanes, .. } = self;
        let row = &mut lanes.crews.stands[line];
        while let Some((at, _)) = row.asks.pop_front(&mut asks.places) {
            asks.fail(at, fault);
        }
        let crowd = row.crowd.filter(|_crowd| !U::WARM);
        lanes.crews.ready(line, &mut lanes.wants);
        if let Some(at) = crowd {
            lanes.short(at);
        }
    }

    pub(crate) fn refuse<L: log::Log>(&mut self, lane: u32, code: kernel::Error, now: timer::Tick) {
        self.lose::<L>(lane, Miss::Refused(code).into(), lanes::Loss::Lost, now);
    }

    /// a lost lane: fails its orders, and its line if no peer is left
    pub(crate) fn lose<L: log::Log>(
        &mut self,
        lane: u32,
        fault: U::Fault,
        loss: lanes::Loss,
        now: timer::Tick,
    ) {
        let crews = &self.lanes.crews;
        let lane = crews.key(lane);
        let orders = crews.slots.open(lane.number(), &crews.rows[lane].free);
        let waits = orders.iter().filter(|&number| {
            let at = crews.order(lane, number);
            self.asks.places[at].is_asked()
        });
        let open = waits.count();
        let end = self.lanes.lose::<L>(lane, fault, (loss, open), now);
        self.close(lane, &orders, fault);
        if let Some(line) = end.drains {
            self.drain(line, fault);
            if !U::WARM {
                return;
            }
        }
        if end.is_short {
            self.lanes.short(end.crowd);
        }
    }

    fn close(
        &mut self,
        lane: line::Key<lanes::Crew<'d, U>>,
        orders: &lanes::Bits<U>,
        fault: U::Fault,
    ) {
        let crew = &mut self.lanes.crews.rows[lane];
        let line = crew.own;
        if let Some(at) = crew.close() {
            self.asks.unkept(at, fault);
            self.drain(line, fault);
        }
        for number in orders.iter() {
            let at = self.lanes.crews.order(lane, number);
            self.asks.told(at);
            self.end(at, Err(U::sent(fault)), false);
        }
    }
}
