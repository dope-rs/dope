use crate::{
    desk::{self, lanes},
    log,
};
use dope::{random, timer, wake};
use dope_sys::socket::addr;
use o3::data::line;

/// the peers of one line, their health and the count of lanes
pub(crate) struct Crowd<'d, U: desk::Pool> {
    pub(crate) stand: line::Key<lanes::Stand<'d, U>>,
    targets: Vec<Target>,
    /// rung when a peer fails, to look up its name again
    hint: Option<wake::Wake<'d>>,
    pub(crate) next: u32,
    pub(crate) lanes: lanes::Count,
    pub(crate) quota: Quota,
    pub(crate) quit: Option<Quit>,
    delay: lanes::Delay,
}

/// the allowed count of lanes, with the numbers that are free
#[derive(Clone, Copy)]
pub(crate) enum Quota {
    /// as many as the questions need
    Any,
    /// at most these
    Most(lanes::Numbers),
    /// always all of these
    Always(lanes::Numbers),
}

impl Quota {
    pub(crate) const fn is_always(self) -> bool {
        matches!(self, Self::Always(_))
    }

    pub(crate) const fn free(self) -> Option<lanes::Numbers> {
        match self {
            Self::Any => None,
            Self::Most(free) | Self::Always(free) => Some(free),
        }
    }

    pub(crate) const fn with(self, free: lanes::Numbers) -> Self {
        match self {
            Self::Any | Self::Most(_) => Self::Most(free),
            Self::Always(_) => Self::Always(free),
        }
    }
}

struct Target {
    address: addr::Internet,
    delay: lanes::Delay,
}

/// one lane of a warm crowd closes at a time
#[derive(PartialEq)]
pub(crate) enum Quit {
    Lane(u32),
    /// it has closed, its successor is not up yet
    Wait,
}

impl<'d, U: desk::Pool> Crowd<'d, U> {
    pub(crate) fn new(stand: line::Key<lanes::Stand<'d, U>>) -> Self {
        Self {
            stand,
            targets: Vec::with_capacity(desk::PEERS),
            hint: None,
            next: 0,
            lanes: lanes::Count::NONE,
            quota: Quota::Any,
            quit: None,
            delay: lanes::Delay::CLEAR,
        }
    }

    /// the next peer to dial
    pub(crate) fn eligible(&self, now: timer::Tick) -> Option<u32> {
        if U::WHOLE {
            return (!self.targets.is_empty() && self.delay.until.is_past(now))
                .then_some(self.next);
        }
        let count = self.targets.len() as u32;
        (self.next..count)
            .chain(0..self.next)
            .find(|&i| self.targets[i as usize].delay.until.is_past(now))
    }

    /// waiting questions that call for one more lane: 0 always, `MAX` never
    pub(crate) fn need(&self) -> u32 {
        use o3::data::set::Bitset;
        let waits = U::WHOLE
            && self.lanes.dialing.sum() != 0
            && (self.lanes.live.sum() == 0 || self.delay.outage.is_some());
        if waits || self.quota.free().is_some_and(Bitset::is_empty) {
            u32::MAX
        } else if U::WARM || self.quota.is_always() {
            if self.targets.is_empty() { u32::MAX } else { 0 }
        } else {
            let lanes = if U::LEAN {
                self.lanes.free()
            } else {
                self.lanes.dialing.sum()
            };
            lanes * U::DEPTH as u32 + 1
        }
    }

    pub(crate) fn is_down(&self) -> bool {
        if U::WHOLE {
            self.delay.is_down
        } else {
            self.targets.iter().all(|target| target.delay.is_down)
        }
    }

    pub(crate) fn address(&self, target: u32) -> addr::Internet {
        self.targets[target as usize].address
    }

    fn peer(&mut self, target: u32) -> (addr::Internet, &mut lanes::Delay) {
        let target = &mut self.targets[target as usize];
        let delay = if U::WHOLE {
            &mut self.delay
        } else {
            &mut target.delay
        };
        (target.address, delay)
    }

    /// when the next paused peer may be dialled
    pub(crate) fn rest(&self, now: timer::Tick) -> timer::Due {
        let wait = |delay: &lanes::Delay| {
            if delay.until.is_past(now) {
                timer::Due::NONE
            } else {
                delay.until
            }
        };
        if U::WHOLE {
            wait(&self.delay)
        } else {
            self.targets
                .iter()
                .map(|peer| wait(&peer.delay))
                .fold(timer::Due::NONE, timer::Due::min)
        }
    }

    /// sets the peers: the new index of each old one, and what changed
    pub(crate) fn aim(
        &mut self,
        peers: &[addr::Internet],
        hint: Option<wake::Wake<'d>>,
    ) -> ([Option<u32>; desk::PEERS], desk::Change) {
        use std::array::from_fn;
        self.hint = hint;
        let mut drain = self.targets.drain(..);
        let mut old: [Option<Target>; desk::PEERS] = from_fn(|_at| drain.next());
        drop(drain);
        let mut moves = [None; desk::PEERS];
        let mut change = desk::Change {
            retired: old.iter().flatten().count() as u32,
            ..desk::Change::default()
        };
        for &address in peers {
            let targets = &mut self.targets;
            if targets.iter().any(|target| target.address == address) {
                continue;
            }
            if targets.len() == desk::PEERS {
                change.over += 1;
                continue;
            }
            let prior = old
                .iter()
                .position(|old| old.as_ref().is_some_and(|old| old.address == address));
            let target = if let Some(i) = prior {
                moves[i] = Some(targets.len() as u32);
                old[i].take()
            } else {
                None
            };
            targets.push(match target {
                Some(target) => {
                    change.kept += 1;
                    change.retired -= 1;
                    target
                }
                None => {
                    change.added += 1;
                    Target {
                        address,
                        delay: lanes::Delay::CLEAR,
                    }
                }
            });
        }
        if self.next as usize >= self.targets.len() {
            self.next = 0;
        }
        (moves, change)
    }

    /// dials a peer: its address and the time limit of the connect
    pub(crate) fn dial(&mut self, target: u32, now: timer::Tick) -> (addr::Internet, timer::Span) {
        self.next = if target + 1 == self.targets.len() as u32 {
            0
        } else {
            target + 1
        };
        let (address, delay) = self.peer(target);
        if !U::WHOLE {
            delay.heal(U::RETRY, now);
            delay.pause::<U>(now);
        }
        let limit = match &delay.outage {
            Some(outage) => outage.limit(U::RETRY),
            None => U::RETRY.limit,
        };
        (address, limit)
    }

    /// a lane to this peer is up: its address if it was down
    pub(crate) fn up(&mut self, lane: &lanes::Peer<'d, U>) -> Option<addr::Internet> {
        use std::mem::replace;
        if U::WARM && matches!(self.quit, Some(Quit::Wait)) {
            self.quit = None;
        }
        let (address, delay) = self.peer(lane.target);
        if U::WHOLE {
            delay.outage = None;
        } else {
            delay.proof = lane.begun;
        }
        delay.until = timer::Due::PAST;
        replace(&mut delay.is_down, false).then_some(address)
    }

    /// a lane to this peer is lost: sets the pause and logs it
    pub(crate) fn lose<L: log::Log>(
        &mut self,
        lane: &lanes::Peer<'d, U>,
        (life, loss, open): (lanes::Life, lanes::Loss, usize),
        fault: U::Fault,
        salt: &random::Salt,
        now: timer::Tick,
    ) {
        let begun = if U::WHOLE && life == lanes::Life::Up {
            now
        } else {
            lane.begun.unwrap_or(now)
        };
        let hint = self.hint;
        let (address, delay) = self.peer(lane.target);
        if !U::WHOLE {
            delay.heal(U::RETRY, now);
            if life == lanes::Life::Up && delay.proof == Some(begun) {
                delay.proof = None;
            }
        }
        if loss == lanes::Loss::Given {
            return;
        }
        if U::WHOLE && loss != lanes::Loss::Over || life == lanes::Life::Dial {
            if delay.outage.is_none() {
                use crate::desk::Outage;
                let share = salt.hash(&(lane.group.at.number(), lane.target, begun.ns()));
                delay.outage = Some(Outage::new(begun, share as u32));
            }
            if let Some(hint) = hint {
                hint.wake();
            }
        }
        delay.pause::<U>(begun);
        let address = address.into_std();
        if life == lanes::Life::Up {
            if open != 0 && delay.told.is_none_or(|told| U::RETRY.is_healed(told, now)) {
                delay.told = Some(now);
                let s = if open == 1 { " was" } else { "s were" };
                let fault = U::sent(fault);
                L::warn(format_args!("{address}: {fault}, {open} question{s} open"));
            }
        } else if !delay.is_down {
            delay.is_down = true;
            let rest = delay.until.rest(now).get();
            if loss == lanes::Loss::Denied {
                L::error(format_args!(
                    "{address}: {fault}, trying again in {rest} ms"
                ));
            } else {
                L::warn(format_args!(
                    "{address}: {fault}, trying again in {rest} ms"
                ));
            }
        }
    }
}
