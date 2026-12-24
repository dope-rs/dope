use crate::{app, codec, endpoint::net::open, packet, stream};
use dope::timer;

/// anti-amplification limit (RFC 9000, 8.1)
#[derive(Clone, Copy, Debug)]
pub(crate) enum Budget {
    Open,
    Owed(u32),
}

impl Budget {
    /// below this no packet is started
    pub(super) const LEAST: u32 = 64;

    pub(super) const fn left(self) -> u32 {
        match self {
            Self::Open => u32::MAX,
            Self::Owed(left) => left,
        }
    }

    pub(super) fn spend(&mut self, size: usize) {
        if let Self::Owed(left) = self {
            *left = left.saturating_sub(size as u32);
        }
    }

    pub(in crate::endpoint) fn earn(&mut self, size: usize) {
        if let Self::Owed(left) = self {
            *left = left.saturating_add(3 * size as u32);
        }
    }
}

/// effect of a new peer address
#[derive(Debug)]
#[must_use]
pub(in crate::endpoint) enum Move {
    Same,
    Near,
    Far,
}

/// how a packet's path relates to ours
#[must_use]
pub(in crate::endpoint) enum Arrival {
    Home,
    Away,
    Refuse,
}

/// a connection's path and its migration (RFC 9000, 9)
pub(crate) struct Road<'d, P> {
    pub(crate) path: P,
    pub(in crate::endpoint) budget: Budget,
    pub(crate) pace: crate::path::Pace,
    pub(in crate::endpoint) width: crate::path::Width,
    mtu: u16,
    peer: u16,
    doubt: Option<Box<Doubt<P>>>,
    pub(super) notes: Notes<'d, P>,
}

pub(super) struct Notes<'d, P> {
    list: Vec<Note<'d, P>>,
    pub(super) told: usize,
}

/// the previous path, until the new one is validated (RFC 9000, 8.2)
struct Doubt<P> {
    path: P,
    pace: Option<crate::path::Pace>,
    asks: [[u8; 8]; 2],
    until: u64,
}

#[derive(Clone, Copy)]
pub(super) struct Note<'d, P> {
    pub(super) path: P,
    pub(super) frame: codec::Frame<'d>,
    pub(super) size: u16,
}

#[derive(Clone, Copy)]
pub(in crate::endpoint) struct Place<P> {
    pub(in crate::endpoint) path: P,
    pub(in crate::endpoint) budget: Budget,
}

impl<'d, P: app::Path> Notes<'d, P> {
    const MOST: usize = 8;

    fn put(&mut self, place: &mut Place<P>, frame: codec::Frame<'d>) {
        let size = place.budget.left().min(crate::path::Width::LEAST.into()) as u16;
        if u32::from(size) >= Budget::LEAST && self.list.len() < Self::MOST {
            place.budget.spend(size.into());
            self.list.push(Note {
                path: place.path,
                frame,
                size,
            });
        }
    }

    pub(super) fn next(&mut self) -> Option<Note<'d, P>> {
        if self.told >= 2 * Self::MOST {
            self.list.clear();
        }
        self.list.last().copied()
    }

    pub(super) fn pass(&mut self) {
        self.list.pop();
        self.told += 1;
    }
}

impl<'d, P: app::Path> Road<'d, P> {
    pub(in crate::endpoint) fn new(path: P, budget: Budget, mtu: u16) -> Self {
        let most = mtu - path.head().len() as u16;
        Self {
            path,
            budget,
            pace: crate::path::Pace::new(crate::path::Width::LEAST),
            width: crate::path::Width::new(most),
            mtu,
            peer: u16::MAX,
            doubt: None,
            notes: Notes {
                list: Vec::new(),
                told: 0,
            },
        }
    }

    pub(in crate::endpoint) fn hear(
        &mut self,
        path: &P,
        side: stream::Side,
        came: &mut usize,
    ) -> Arrival {
        if self.path == *path {
            use std::mem::take;
            self.budget.earn(take(came));
            Arrival::Home
        } else if side == stream::Side::Client {
            Arrival::Refuse
        } else {
            Arrival::Away
        }
    }

    pub(super) fn front<'a>(
        &'a self,
        to: &'a packet::Cid,
        size: u16,
        owed: u16,
    ) -> open::Front<'a> {
        open::Front::new(self.path.head(), to, size, owed)
    }

    pub(in crate::endpoint) fn burst(&self) -> u16 {
        use dope::queue::Packets;
        (Packets::MOST / u32::from(self.width.now())) as u16
    }

    pub(in crate::endpoint) const fn place(&self) -> Place<P> {
        Place {
            path: self.path,
            budget: self.budget,
        }
    }

    pub(in crate::endpoint) const fn is_odd(&self) -> bool {
        self.doubt.is_some() | !self.notes.list.is_empty()
    }

    pub(in crate::endpoint) fn answer(&mut self, place: &mut Place<P>, data: [u8; 8]) {
        if place.path == self.path {
            place.budget = self.budget;
        }
        self.notes.put(place, codec::Frame::Answer(data));
        if place.path == self.path {
            self.budget = place.budget;
        }
    }

    pub(in crate::endpoint) fn follow(
        &mut self,
        place: Place<P>,
        asks: [[u8; 8]; 2],
        now: u64,
    ) -> Move {
        let mut moved = self.back();
        if place.path == self.path {
            return moved;
        }
        if let Move::Same = moved {
            moved = Move::Near;
        }
        let mut old = None;
        if !place.path.is_near(&self.path) {
            use std::mem::replace;
            old = Some(replace(
                &mut self.pace,
                crate::path::Pace::new(crate::path::Width::LEAST),
            ));
            moved = Move::Far;
        }
        self.pace.trip.heard();
        self.doubt = Some(Box::new(Doubt {
            path: self.path,
            pace: old,
            asks,
            until: now + self.pace.trip.rest(),
        }));
        self.enter(place.path, matches!(moved, Move::Far));
        self.budget = place.budget;
        self.ask();
        moved
    }

    pub(super) fn ask(&mut self) {
        let Some(doubt) = &self.doubt else { return };
        let asks = doubt.asks;
        let mut old = Place {
            path: doubt.path,
            budget: Budget::Open,
        };
        let mut new = Place {
            path: self.path,
            budget: self.budget,
        };
        self.notes.put(&mut new, codec::Frame::Ask(asks[0]));
        self.budget = new.budget;
        self.notes.put(&mut old, codec::Frame::Ask(asks[1]));
    }

    pub(super) fn back(&mut self) -> Move {
        let Some(doubt) = self.doubt.take() else {
            return Move::Same;
        };
        self.budget = Budget::Open;
        let moved = match doubt.pace {
            Some(mut pace) => {
                pace.clear();
                self.pace = pace;
                Move::Far
            }
            None => Move::Near,
        };
        self.enter(doubt.path, matches!(moved, Move::Far));
        moved
    }

    fn enter(&mut self, path: P, far: bool) {
        let head = path.head().len();
        let is_same = head == self.path.head().len();
        self.path = path;
        if far || !is_same {
            let most = self.mtu - head as u16;
            self.width = crate::path::Width::new(most.min(self.peer));
            self.pace.resize(self.width.now());
        }
    }

    pub(in crate::endpoint) fn peer(&mut self, most: u64) {
        self.peer = most.min(self.peer.into()) as u16;
        self.width.peer(most);
    }

    pub(in crate::endpoint) fn proven(&mut self, data: [u8; 8]) -> Move {
        let Some(doubt) = &self.doubt else {
            return Move::Same;
        };
        if data == doubt.asks[1] {
            return self.back();
        }
        if data == doubt.asks[0] {
            self.doubt = None;
            self.budget = Budget::Open;
        }
        Move::Same
    }

    pub(super) fn lost(&mut self, size: u16, now: timer::Tick) {
        if size > crate::path::Width::LEAST && self.width.is_lost(now) {
            self.pace.resize(self.width.now());
        }
    }

    pub(in crate::endpoint) fn due(&self) -> Option<u64> {
        Some(self.doubt.as_ref()?.until)
    }
}
