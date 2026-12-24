use crate::{
    app, codec,
    endpoint::{
        net::{self, open},
        shared,
    },
    stream, tls,
};
use dope::{queue, timer};
use dope_manifold::post;

/// a connection's output: packets, keys and socket
pub(crate) struct Out<'a, 'd, P, I> {
    pub(crate) net: &'a mut net::Net<'d, P>,
    pub(in crate::endpoint) keys: &'a mut tls::Keys,
    pub(in crate::endpoint) all: &'a mut shared::Shared<'d>,
    pub(crate) now: timer::Tick,
    pub(in crate::endpoint) mail: &'a mut I,
}

impl<'d, P: app::Path, I: post::Post<'d>> Out<'_, 'd, P, I> {
    fn draft(&mut self) -> Result<&mut open::Open<'d>, net::Stop> {
        if self.net.draft.open.is_none() {
            self.begin()?;
        }
        let packet = self.net.draft.open.as_mut();
        packet.ok_or(net::Block::Page.into())
    }

    #[cold]
    fn begin(&mut self) -> Result<(), net::Stop> {
        let state = &mut *self.net;
        state.admit(self.mail.left(), self.now.ns())?;
        let mut size = state.road.width.now();
        if state.draft.probes > 0 {
            use crate::path::Width;
            size = size.min(Width::LEAST);
        }
        let front = state
            .road
            .front(state.ids.peer.now(), size, state.packets.seen.room());
        if state.packets.is_short() {
            let spare = &mut self.all.pages.spare;
            state.draft.open = state.packets.again(&front, self.keys, spare, self.mail)?;
        }
        if state.draft.open.is_none() {
            let page = self.mail.blank().or(Err(net::Block::Page))?;
            state.draft.open = Some(front.blank(page));
        }
        state.draft.left -= 1;
        state.draft.probes = state.draft.probes.saturating_sub(1);
        Ok(())
    }

    pub(in crate::endpoint) fn ready(&mut self, least: usize) -> Result<usize, net::Stop> {
        let open = self.net.draft.open.as_mut();
        if open.is_some_and(|open| open.spare() < least) {
            self.finish()?;
        }
        Ok(self.draft()?.spare())
    }

    pub(in crate::endpoint) fn owed(&mut self) -> Result<(), net::Stop> {
        while !self.net.draft.owed.is_empty() {
            self.draft()?;
            let draft = &mut self.net.draft;
            let place = draft.open.as_mut().zip(draft.owed.front());
            if place.is_some_and(|(open, frame)| open.frame(frame).is_ok()) {
                draft.owed.pop_front();
            } else {
                self.finish()?;
            }
        }
        Ok(())
    }

    /// space in the packet for the next `most` bytes of a stream
    pub(in crate::endpoint) fn near(
        &mut self,
        go: &stream::Go,
        id: stream::Id,
        most: usize,
    ) -> Result<Option<&mut [u8]>, net::Stop> {
        if go.free().min(self.net.limits.credit.cap.left()) < most as u64 {
            return Ok(None);
        }
        Ok(self.draft()?.lend((id, go.sent()), most))
    }

    pub(in crate::endpoint) fn sent(
        &mut self,
        go: &mut stream::Go,
        id: stream::Id,
        (count, fin): (usize, bool),
    ) {
        if let Some(open) = &mut self.net.draft.open {
            open.sent(id, count, fin);
            go.pass(count, fin);
            self.net.limits.credit.cap.spend(count as u64);
        }
    }

    pub(in crate::endpoint) fn stream(
        &mut self,
        go: &mut stream::Go,
        id: stream::Id,
        rest: &mut &[u8],
        fin: bool,
    ) -> Result<(), net::Stop> {
        use crate::stream::End;
        if matches!(go.end(), End::Over | End::Cut(_)) {
            *rest = &[];
            return Ok(());
        }
        let most = go.cap.left().min(self.net.limits.credit.cap.left());
        let mut part = &rest[..most.min(rest.len() as u64) as usize];
        let is_last = fin && part.len() == rest.len();
        while !part.is_empty() {
            let sent = self.draft()?.stream((id, go.sent()), part, is_last);
            let count = sent.unwrap_or(0);
            part = &part[count..];
            go.pass(count, is_last && part.is_empty());
            self.net.limits.credit.cap.spend(count as u64);
            *rest = &rest[count..];
            if !part.is_empty() {
                self.finish()?;
            }
        }
        if !rest.is_empty() {
            let state = &mut *self.net;
            state.limits.blocked(go, id, &mut state.draft)?;
            return Err(net::Block::Credit.into());
        }
        if fin && go.end() != End::Over {
            return self.fin(go, id);
        }
        Ok(())
    }

    #[cold]
    fn fin(&mut self, go: &mut stream::Go, id: stream::Id) -> Result<(), net::Stop> {
        let open = self.net.draft.open.as_mut();
        if let Some(kind) = open.and_then(|open| open.last(id)) {
            *kind |= 1;
        } else {
            while self.draft()?.stream((id, go.sent()), &[], true).is_none() {
                self.finish()?;
            }
        }
        go.pass(0, true);
        Ok(())
    }

    pub(crate) fn datagram(&mut self, size: usize) -> Result<queue::Space<'_>, net::Stop> {
        self.net.draft.settle();
        while !self.draft()?.has_room(size) {
            let open = self.draft()?;
            if open.spot.is_blank() {
                open.frame(&codec::Frame::Ping)
                    .or(Err(codec::Code::Internal))?;
            }
            self.finish()?;
        }
        self.net.draft.datagram(size).ok_or(net::Block::Page.into())
    }

    pub(in crate::endpoint) fn repeat(&mut self) -> Result<(), net::Stop> {
        while self.net.packets.is_short() {
            self.draft()?;
            self.finish()?;
        }
        while self.net.draft.probes > 0 {
            if self.draft()?.frame(&codec::Frame::Ping).is_err() {
                break;
            }
            self.finish()?;
        }
        Ok(())
    }

    /// sends the open packet, then an ACK alone if one is still due
    pub(in crate::endpoint) fn close(&mut self) -> Result<(), net::Stop> {
        self.finish()?;
        let state = &mut *self.net;
        if !state.packets.seen.is_due(self.now) {
            return Ok(());
        }
        let left = state.road.budget.left();
        if left < net::Budget::LEAST {
            return Err(net::Block::Budget.into());
        }
        let page = self.mail.blank().or(Err(net::Block::Page))?;
        let size = left.min(state.road.width.now().into()) as u16;
        let front = state.road.front(state.ids.peer.now(), size, 0);
        state.draft.open = Some(front.blank(page));
        self.finish()
    }

    pub(in crate::endpoint) fn widen(&mut self) -> Result<(), net::Stop> {
        let now = self.now;
        let state = &mut *self.net;
        if !state.road.width.is_due(now) || !matches!(state.road.budget, net::Budget::Open) {
            return Ok(());
        }
        state.admit(self.mail.left(), now.ns())?;
        let page = self.mail.blank().or(Err(net::Block::Page))?;
        let Some(size) = state.road.width.probe(now) else {
            self.mail.free(page);
            return Ok(());
        };
        state.draft.left -= 1;
        let front = state.road.front(state.ids.peer.now(), size, 0);
        state.draft.open = Some(front.probe(page));
        self.finish()
    }

    fn finish(&mut self) -> Result<(), net::Stop> {
        let state = &mut *self.net;
        let now = self.now;
        let seen = &mut state.packets.seen;
        let Some(mut open) = state.draft.open.take() else {
            return Ok(());
        };
        if open.spot.is_blank() && !seen.is_due(now) {
            self.mail.free(open.page);
            return Ok(());
        }
        let Ok(right) = self.mail.right() else {
            state.draft.open = Some(open);
            return Err(net::Block::Page.into());
        };
        let mut next = 0;
        if seen.is_owed() {
            next = open.ack(seen, now);
        }
        let sealed = open.seal(state.packets.next, self.keys);
        let way = state.way();
        let size = self.send((open.page, open.spot), (sealed, next), (right, way))?;
        self.net.road.budget.spend(size.into());
        Ok(())
    }

    /// sends a sealed packet, returns its size
    fn send(
        &mut self,
        (mut page, spot): (net::Page<'d>, open::Spot),
        (sealed, seen): (Result<usize, codec::Code>, u64),
        (right, way): (post::Right<I::Turn>, post::Way),
    ) -> Result<u16, net::Stop> {
        use crate::endpoint::net::open::Worth;
        let state = &mut *self.net;
        let now = self.now;
        let number = state.packets.next;
        let end = match sealed {
            Ok(end) => end,
            Err(code) => {
                self.mail.back(right);
                self.mail.free(page);
                return Err(code.into());
            }
        };
        state.packets.step(&mut self.all.names);
        let size = spot.size(end);
        let asks = spot.worth != Worth::Quiet;
        state.road.pace.left(size, asks);
        page.owner = state.row;
        page.mark(0..end);
        let mut page = Some(self.mail.send(right, page, way));
        if spot.worth != Worth::Keeps
            && let Some(page) = page.take()
        {
            self.mail.drop(page);
        }
        if asks {
            use crate::endpoint::net::packets::Kept;
            let kept = Kept {
                page,
                spot,
                seen,
                plain: false,
            };
            state.packets.held += u32::from(kept.page.is_some());
            state.packets.spoke.get_or_insert(now);
            state.packets.flight.push(number, now.ns(), size, kept);
        }
        Ok(size)
    }

    pub(in crate::endpoint) fn notes(&mut self) -> Result<(), net::Stop> {
        while let Some(note) = self.net.road.notes.next() {
            use crate::endpoint::net::open::Front;
            let right = self.mail.right().or(Err(net::Block::Page))?;
            let Ok(page) = self.mail.blank() else {
                self.mail.back(right);
                return Err(net::Block::Page.into());
            };
            let state = &mut *self.net;
            state.road.notes.pass();
            let front = Front::new(note.path.head(), state.ids.peer.now(), note.size, 0);
            let mut open = front.note(page, &note.frame);
            let way = post::Way {
                to: note.path.address(),
                ..state.way()
            };
            let sealed = open.seal(state.packets.next, self.keys);
            let _size = self.send((open.page, open.spot), (sealed, 0), (right, way))?;
        }
        Ok(())
    }

    pub(in crate::endpoint) fn tell(
        &mut self,
        (top, code): (bool, codec::Varint),
    ) -> Result<(), net::Stop> {
        let state = &mut *self.net;
        if state.draft.open.is_none() {
            if state.road.budget.left() < net::Budget::LEAST {
                return Err(net::Block::Budget.into());
            }
            let page = self.mail.blank().or(Err(net::Block::Page))?;
            let size = state.road.width.now();
            let mut open = state.road.front(state.ids.peer.now(), size, 0).blank(page);
            let reason = &[];
            let result = open.frame(&codec::Frame::Close {
                app: top,
                code,
                reason,
            });
            state.draft.open = Some(open);
            result.or(Err(codec::Code::Internal))?;
        }
        self.finish()
    }
}
