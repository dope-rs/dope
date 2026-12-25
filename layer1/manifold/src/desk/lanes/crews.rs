use crate::desk::{self, asks, lanes};
use dope_sys::kernel;
use o3::data::line;

/// the lanes, their lines, and the lane whose turn it is
pub(crate) struct Crews<'d, U: desk::Pool> {
    pub(crate) rows: line::Rows<lanes::Crew<'d, U>, 2>,
    pub(crate) stands: line::Rows<lanes::Stand<'d, U>, 1>,
    pub(crate) slots: lanes::Slots<'d, U>,
    pub(crate) call: Option<line::Key<lanes::Crew<'d, U>>>,
    /// whether an asker has left a running order since a disk looked
    pub(crate) is_left: bool,
}

fn add<T, const K: usize>(rows: &mut line::Rows<T, K>, own: T) -> line::Key<T> {
    let Ok(room) = rows.room() else {
        kernel::raw::Native::invalid(format_args!("no number for one more row"))
    };
    room.push(own)
}

impl<'d, U: desk::Pool> Crews<'d, U> {
    pub(crate) const BLANK: Self = Self {
        rows: line::Rows::BLANK,
        stands: line::Rows::BLANK,
        slots: lanes::Slots::BLANK,
        call: None,
        is_left: false,
    };

    /// the line of the first group
    pub(crate) fn first(&self) -> Option<line::Key<lanes::Stand<'d, U>>> {
        self.stands.key(0)
    }

    pub(crate) fn reserve(&mut self, count: usize) {
        self.rows.reserve(count);
        self.slots.reserve(count);
        self.stands.reserve(count);
    }

    pub(crate) fn line(&mut self) -> line::Key<lanes::Stand<'d, U>> {
        add(&mut self.stands, lanes::Stand::BLANK)
    }

    pub(crate) fn hire(&mut self, group: desk::Group<'d, U>) -> desk::Lane<'d, U> {
        use crate::desk::lanes::{Bits, Free, Life, Peer};
        self.slots.hire();
        let own = self.line();
        let crew = lanes::Crew {
            free: Free::ALL,
            left: Bits::NONE,
            window: lanes::Window::BLANK,
            wake: None,
            own,
            pin: lanes::Pin::Free(lanes::Share::NONE),
            peer: Peer {
                life: Life::Free,
                group,
                target: 0,
                number: None,
                begun: None,
                arrived: false,
            },
        };
        desk::Lane {
            at: add(&mut self.rows, crew),
        }
    }

    pub(crate) fn key(&self, number: u32) -> line::Key<lanes::Crew<'d, U>> {
        let Some(lane) = self.rows.key(number) else {
            kernel::raw::Native::invalid(format_args!("lane {number}"))
        };
        lane
    }

    /// the question that runs under this number
    pub(crate) fn order(
        &self,
        lane: line::Key<lanes::Crew<'d, U>>,
        number: u8,
    ) -> line::Key<asks::Place<'d, U>> {
        let Some(at) = self.slots.last(lane.number(), number) else {
            kernel::raw::Native::invalid(format_args!("order {number} of nobody"))
        };
        at
    }

    /// whether a question waits in the first line
    pub(crate) fn is_waiting(&self) -> bool {
        let first = self.first();
        first.is_some_and(|line| !self.stands[line].asks.is_empty())
    }

    /// lists the line if one of its lanes has work, else unlists it
    pub(crate) fn ready(
        &mut self,
        at: line::Key<lanes::Stand<'d, U>>,
        wants: &mut lanes::Wants<'d, U>,
    ) {
        let stand = &self.stands[at];
        let is_ready = stand.lanes.front().is_some_and(|lane| {
            !stand.asks.is_empty() || matches!(self.rows[lane].pin, lanes::Pin::Left(_))
        });
        if is_ready {
            wants.call().ready.push_back(&mut self.stands, at);
        } else if let Some(stand) = wants.call().ready.remove(&mut self.stands, at) {
            stand.round = 0;
        }
    }

    /// the next lane, with its share of the line
    pub(crate) fn call(&mut self, wants: &mut lanes::Wants<'d, U>) -> Option<u32> {
        self.recall();
        let (at, stand) = wants.call().ready.pop_front(&mut self.stands)?;
        let left = if U::LEAN {
            stand.asks.len()
        } else {
            if stand.round == 0 {
                stand.round = stand.lanes.len();
            }
            let share = stand.asks.len().div_ceil(stand.round);
            stand.round -= 1;
            share
        };
        let Some((lane, crew)) = stand.lanes.pop_front(&mut self.rows) else {
            kernel::raw::Native::invalid(format_args!("stand {}", at.number()))
        };
        if let lanes::Pin::Free(share) | lanes::Pin::Held(_, share) = &mut crew.pin {
            *share = lanes::Share::new(left, crew.free.count());
        }
        self.call = Some(lane);
        self.ready(at, wants);
        Some(lane.number())
    }

    /// ends a turn and its share
    pub(crate) fn recall(&mut self) {
        if let Some(lane) = self.call.take()
            && let lanes::Pin::Free(share) | lanes::Pin::Held(_, share) = &mut self.rows[lane].pin
        {
            *share = lanes::Share::NONE;
        }
    }

    /// takes a lane out of its line
    pub(crate) fn unlink(
        &mut self,
        lane: line::Key<lanes::Crew<'d, U>>,
        wants: &mut lanes::Wants<'d, U>,
    ) {
        let line = self.rows[lane].line();
        self.stands[line].lanes.remove(&mut self.rows, lane);
        if self.call == Some(lane) {
            self.recall();
        }
        self.ready(line, wants);
    }

    /// one reader less of the window
    pub(crate) fn hide(
        &mut self,
        lane: line::Key<lanes::Crew<'d, U>>,
        wants: &mut lanes::Wants<'d, U>,
    ) {
        let window = &mut self.rows[lane].window;
        window.shown -= 1;
        if window.shown == 0 {
            wants.call().returned.push_back(&mut self.rows, lane);
        }
    }

    /// a lane whose window has no reader, and whether input waited for that
    pub(crate) fn returned(&mut self, wants: &mut lanes::Wants<'d, U>) -> Option<(u32, bool)> {
        while let Some((lane, crew)) = wants.call().returned.pop_front(&mut self.rows) {
            let window = &mut crew.window;
            if window.rx.is_some() && window.shown == 0 {
                use std::mem::take;
                return Some((lane.number(), take(&mut window.stopped)));
            }
        }
        None
    }

    /// numbers below `count` that no lane of the group has
    pub(crate) fn share(
        &mut self,
        group: line::Key<lanes::Crowd<'d, U>>,
        count: u32,
    ) -> lanes::Numbers {
        use crate::desk::lanes::numbers;
        let mut free = numbers(count);
        for (_, crew) in self.rows.iter_mut() {
            let peer = &mut crew.peer;
            if peer.group.at == group
                && let Some(n) = peer.number
            {
                let one = lanes::Numbers::one(n);
                if free.common(one).is_empty() {
                    peer.number = None;
                }
                free = free.without(one);
            }
        }
        self.give(group, free)
    }

    /// numbers the lanes that have none, returns the rest
    pub(crate) fn give(
        &mut self,
        group: line::Key<lanes::Crowd<'d, U>>,
        mut free: lanes::Numbers,
    ) -> lanes::Numbers {
        for (_, crew) in self.rows.iter_mut() {
            let peer = &mut crew.peer;
            if peer.group.at == group
                && peer.life.is_counted()
                && peer.number.is_none()
                && let Some((first, rest)) = free.split_first()
            {
                peer.number = Some(first);
                free = rest;
            }
        }
        free
    }
}
