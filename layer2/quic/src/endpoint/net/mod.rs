use crate::{
    app, codec,
    endpoint::{names, shared},
    packet,
    packet::ids,
    stream,
};
use dope::{queue, timer};
use dope_manifold::{io, post};
use std::collections;

mod block;
mod crypto;
mod open;
mod out;
mod packets;
mod road;
mod sheet;

pub(crate) use block::{Block, Stop};
pub(super) use crypto::Crypto;
pub(crate) use out::Out;
pub(super) use road::{Arrival, Move, Place};
pub(crate) use road::{Budget, Road};
pub(super) use sheet::Sheet;

/// the page of a packet
pub(super) type Page<'d> = queue::Loan<'d, (), queue::Page<'d>>;

/// the packet being written, and the control frames to send
pub(super) struct Draft<'d> {
    pub(super) open: Option<open::Open<'d>>,
    wrote: u32,
    owed: collections::VecDeque<codec::Frame<'d>>,
    pub(super) left: u16,
    is_full: bool,
    pub(super) probes: u8,
}

pub(super) struct Ids {
    pub(super) own: ids::Own,
    pub(super) peer: ids::Peer,
    pub(super) used: packet::Id,
}

pub(crate) struct Limits {
    pub(super) credit: stream::Credit,
    pub(crate) peer: codec::Params,
    idle: timer::Span,
}

/// the transport state of a connection
pub(crate) struct Net<'d, P> {
    pub(super) row: u32,
    pub(super) crypto: Crypto,
    pub(crate) road: Road<'d, P>,
    pub(super) packets: packets::Packets,
    pub(super) draft: Draft<'d>,
    pub(super) ids: Ids,
    pub(crate) limits: Limits,
    pub(super) heard: timer::Tick,
}

pub(super) fn first(one: Option<u64>, other: Option<u64>) -> Option<u64> {
    match (one, other) {
        (Some(one), Some(other)) => Some(one.min(other)),
        (one, other) => one.or(other),
    }
}

impl<'d> Draft<'d> {
    const OWED: usize = 256;

    const fn new() -> Self {
        Self {
            open: None,
            wrote: 0,
            owed: collections::VecDeque::new(),
            left: 0,
            is_full: false,
            probes: 0,
        }
    }

    fn datagram(&mut self, size: usize) -> Option<queue::Space<'_>> {
        let room = self.open.as_mut()?.datagram(size)?;
        Some(queue::Space::new(room, &mut self.wrote))
    }

    /// the space that a stream has reserved in the packet
    pub(super) fn lent(&mut self) -> &mut [u8] {
        let open = self.open.as_mut();
        open.map_or(&mut [], |open| open.lent())
    }

    /// takes back `count` bytes written into the packet
    pub(super) fn recall(&mut self, count: usize) -> &[u8] {
        let open = self.open.as_mut();
        open.map_or(&[], |open| open.recall(count))
    }

    /// ends the app's last datagram
    pub(super) fn settle(&mut self) {
        use std::mem::take;
        let count = take(&mut self.wrote) as usize;
        if count != 0
            && let Some(open) = &mut self.open
        {
            open.settle(count);
        }
    }

    pub(super) fn owe(&mut self, frame: codec::Frame<'d>) -> Result<(), codec::Code> {
        if self.owed.len() == Self::OWED {
            return Err(codec::Code::Internal);
        }
        self.owed.push_back(frame);
        Ok(())
    }

    pub(super) fn is_behind(&self) -> bool {
        !self.owed.is_empty() | (self.probes != 0)
    }
}

impl Ids {
    pub(super) fn issue(
        &mut self,
        row: u32,
        names: &mut names::Names,
        draft: &mut Draft<'_>,
    ) -> Result<(), codec::Code> {
        while self.own.is_short() {
            let id = names.issue(row).or(Err(codec::Code::Internal))?;
            draft.owe(self.own.issue(id, names.token(id)))?;
        }
        Ok(())
    }

    pub(super) fn learn(
        &mut self,
        row: u32,
        names: &mut names::Names,
        (index, prior): (codec::Varint, codec::Varint),
        (id, token): (packet::Cid, [u8; 16]),
    ) -> Result<[Option<codec::Varint>; 3], codec::Code> {
        names.forget(&self.peer);
        let result = self.peer.take(index, prior, id, token);
        names.learn(row, &self.peer);
        result
    }
}

impl Limits {
    pub(super) const fn go(&self, dir: stream::Dir) -> Option<u64> {
        match dir {
            stream::Dir::Bi => Some(self.peer.stream[0]),
            stream::Dir::Uni => None,
        }
    }

    /// sends DATA_BLOCKED or STREAM_DATA_BLOCKED once per limit
    #[cold]
    fn blocked(
        &mut self,
        go: &mut stream::Go,
        id: stream::Id,
        draft: &mut Draft<'_>,
    ) -> Result<(), codec::Code> {
        if let Some(limit) = go.blocked() {
            let limit = codec::Limit::Stream(id, codec::Varint::most(limit));
            draft.owe(codec::Frame::Blocked(limit))?;
        }
        if let Some(limit) = self.credit.cap.blocked() {
            let limit = codec::Limit::Data(codec::Varint::most(limit));
            draft.owe(codec::Frame::Blocked(limit))?;
        }
        Ok(())
    }

    fn span(&self, own: timer::Span, least: u64) -> timer::Span {
        match self.peer.idle {
            0 => own,
            ms => own.min(timer::Span::ms(ms.max(least))),
        }
    }

    /// what the peer has said, and how long we let it be silent
    pub(super) fn settle(&mut self, peer: codec::Params, idle: timer::Span) {
        self.peer = peer;
        self.idle = self.span(idle, 0);
    }
}

impl<'d, P: app::Path> Net<'d, P> {
    pub(super) fn new(
        row: u32,
        path: P,
        budget: Budget,
        (own, peer): (packet::Id, packet::Cid),
        (mtu, data): (u16, u32),
        now: timer::Tick,
    ) -> Self {
        Self {
            row,
            crypto: Crypto::default(),
            road: Road::new(path, budget, mtu),
            packets: packets::Packets::new(),
            draft: Draft::new(),
            ids: Ids {
                own: ids::Own::new(own),
                peer: ids::Peer::new(peer),
                used: own,
            },
            limits: Limits {
                credit: stream::Credit::new(data),
                peer: codec::Params::NONE,
                idle: timer::Span::NEVER,
            },
            heard: now,
        }
    }

    pub(super) fn take(&mut self, count: u64) -> Result<(), codec::Code> {
        let Some(limit) = self.limits.credit.take(count) else {
            return Ok(());
        };
        let limit = codec::Limit::Data(codec::Varint::most(limit));
        self.draft.owe(codec::Frame::Max(limit))
    }

    pub(crate) const fn unheard(&self) -> Option<timer::Tick> {
        self.packets.spoke
    }

    fn after<T: io::Pace>(&self, idle: timer::Span) -> timer::Due {
        match self.packets.spoke {
            Some(at) => at.after(idle.min(T::SEND)),
            None => self.heard.after(idle),
        }
    }

    pub(super) fn quiet<T: io::Pace>(&self) -> timer::Due {
        self.after::<T>(self.limits.idle)
    }

    pub(super) fn silence<T: io::Pace>(&self, idle: timer::Span) -> timer::Due {
        let least = 3 * self.road.pace.trip.probe(true) / 1_000_000;
        self.after::<T>(self.limits.span(idle, least))
    }

    pub(super) fn due(&self) -> Option<u64> {
        self.packets.due(&self.road.pace, self.crypto.sure)
    }

    pub(super) fn expire<I: post::Post<'d>>(&mut self, wire: &mut post::Wire<'d, I>) {
        let now = wire.pass.now;
        let is_late = |due: Option<u64>| due.is_some_and(|at| at <= now.ns());
        if is_late(self.crypto.due(&self.road.pace))
            && let Some(hand) = &mut self.crypto.hand
        {
            hand.spaces.expire(&mut self.road.pace, now.ns());
            self.draft.probes = 2;
            self.packets.repeat();
        }
        let due = self.due();
        if is_late(self.road.due()) {
            let moved = self.road.back();
            self.moved(moved, &mut wire.out);
        }
        if !is_late(due) {
            return;
        }
        if self.packets.is_passed() {
            self.packets.lose(&mut self.road, now);
            return;
        }
        self.road.pace.trip.again();
        self.road.ask();
        self.draft.probes = 2;
        if let Some(size) = self.packets.repeat() {
            self.road.lost(size, now);
        }
    }

    pub(super) fn follow<I: post::Post<'d>>(
        &mut self,
        place: Place<P>,
        to: packet::Id,
        all: &mut shared::Shared<'d>,
        wire: &mut post::Wire<'d, I>,
    ) -> Result<(), codec::Code> {
        let asks = [(); 2].map(|()| all.names.random().to_be_bytes());
        let moved = self.road.follow(place, asks, wire.pass.now.ns());
        self.moved(moved, &mut wire.out);
        if to != self.ids.used {
            all.names.forget(&self.ids.peer);
            let gone = self.ids.peer.fresh();
            all.names.learn(self.row, &self.ids.peer);
            if let Some(index) = gone {
                self.draft.owe(codec::Frame::Retire(index))?;
            }
        }
        Ok(())
    }

    pub(super) fn moved<I: post::Post<'d>>(&mut self, moved: Move, mail: &mut I) {
        match moved {
            Move::Same => return,
            Move::Near => {}
            Move::Far => self.packets.moved(),
        }
        if let Some(open) = self.draft.open.take() {
            let page = mail.keep(open.page);
            let next = self.packets.next;
            self.packets
                .put(next, page, open.spot.base, open.spot.frames);
        }
    }

    pub(super) fn clear<I: post::Post<'d>>(&mut self, mail: &mut I) {
        self.packets.clear(mail);
        if let Some(open) = self.draft.open.take() {
            mail.free(open.page);
        }
        self.draft.owed.clear();
    }

    pub(super) fn way(&self) -> post::Way {
        post::Way {
            to: self.road.path.address(),
            flow: self.ids.peer.now().flow(),
        }
    }

    fn admit(&mut self, left: u32, now: u64) -> Result<(), Block> {
        let size = self.road.width.now();
        if self.road.budget.left() < u32::from(size) {
            return Err(Block::Budget);
        }
        let pace = &mut self.road.pace;
        let mut count = 1;
        if self.draft.is_full {
            count = pace.burst().min(left / 3).max(1);
        }
        let is_new = !self.packets.is_short();
        let result = if self.draft.left == 0 {
            Err(Block::Enough)
        } else if self.draft.probes > 0 {
            Ok(())
        } else if is_new && left == 0 {
            Err(Block::Page)
        } else if is_new && self.packets.held + count > left {
            Err(Block::Window)
        } else {
            use crate::path::Wait;
            let wait = pace.admit(size, count, now);
            if wait == Err(Wait::Window) {
                pace.full = self.packets.next;
            }
            wait.map_err(Block::from)
        };
        self.draft.is_full = result.is_err();
        result
    }

    pub(crate) fn room(&self) -> usize {
        let peer = self
            .limits
            .peer
            .datagram
            .saturating_sub(open::Open::HEAD as u64);
        let size = self.road.width.now();
        let front = self.road.front(self.ids.peer.now(), size, 0);
        front.left().min(peer as usize)
    }

    pub(super) fn shake<I: post::Post<'d>>(
        &mut self,
        wire: &mut post::Wire<'d, I>,
    ) -> Result<(), Stop> {
        let way = self.way();
        let Some(hand) = &mut self.crypto.hand else {
            return Ok(());
        };
        let spaces = &mut hand.spaces;
        let now = wire.pass.now;
        loop {
            use crate::path::Width;
            let mut asks = spaces.is_asking();
            let mut stop = Ok(());
            if asks && self.draft.probes > 0 {
                self.draft.probes -= 1;
            } else if asks && let Err(wait) = self.road.pace.admit(Width::LEAST, 1, now.ns()) {
                asks = false;
                stop = Err(Block::from(wait).into());
            }
            if !asks && !spaces.is_owed() {
                return stop;
            }
            let road = &mut self.road;
            let mut page = Sheet::new(&road.path, &mut road.budget, &mut wire.out)?;
            let own = self.ids.own.first().into();
            let ids = (self.ids.peer.now(), &own);
            let size = spaces.write(ids, page.bytes(), asks, &mut road.pace, now);
            let count = size.as_ref().ok().copied().flatten().unwrap_or(0);
            page.send(count, way, &mut wire.out);
            if size?.is_none() {
                return Err(Block::Budget.into());
            }
        }
    }

    pub(super) fn tell<I: post::Post<'d>>(
        &mut self,
        (top, code): (bool, codec::Varint),
        mail: &mut I,
    ) -> Result<(), Stop> {
        let way = self.way();
        let Some(hand) = &mut self.crypto.hand else {
            return Ok(());
        };
        let code = if top {
            codec::Code::App as u64
        } else {
            code.get()
        };
        let mut page = Sheet::new(&self.road.path, &mut self.road.budget, mail)?;
        let own = self.ids.own.first().into();
        let ids = (self.ids.peer.now(), &own);
        let size = hand.spaces.close(ids, code as u16, page.bytes());
        page.send(size, way, mail);
        Ok(())
    }
}
