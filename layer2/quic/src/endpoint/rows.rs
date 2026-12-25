use crate::{
    app,
    endpoint::{self, dials, door, link},
    stream,
};
use dope::timer;
use dope_manifold::{io::layer, keep, post, worker};

/// an endpoint and its connections, for one turn
pub(super) struct Rows<'a, 'd, A: app::App<'d>, I, const N: usize, const ROWS: u32> {
    pub(super) own: &'a mut endpoint::Endpoint<'d, A, N, ROWS>,
    pub(super) work: &'a mut endpoint::Peers<'d, A, N, ROWS>,
    pub(super) host: &'a mut A::Host,
    pub(super) wire: &'a mut post::Wire<'d, I>,
}

type Row<'a, 'd, A, const N: usize> = keep::Member<'a, endpoint::Place<'d, A, N>>;

impl<'d, A, I, const N: usize, const ROWS: u32> Rows<'_, 'd, A, I, N, ROWS>
where
    A: app::App<'d>,
    I: post::Post<'d>,
{
    const LOOKS: u32 = 8;

    /// why there is no place for want of bytes
    fn short() -> layer::Why {
        layer::Why::Fault("the worker has no memory for it".into())
    }

    fn place(&mut self, due: timer::Due) -> Result<u32, layer::Why> {
        let full = layer::Why::Full(self.own.all.seats.most);
        if self.own.all.seats.is_full(self.work.count())
            && self.spare(link::Lack::Row, &mut { Self::LOOKS }).is_none()
        {
            let at = self.own.all.seats.first().ok_or(full)?;
            if endpoint::peer(self.work, at).ok_or(full)?.is_held() {
                return Err(full);
            }
            self.over(at, app::Closed::Spare);
            self.free(at);
        }
        let member = self.work.open(self.host, due).ok_or(full)?;
        let at = member.row();
        let all = &mut self.own.all;
        if all.links.reach(at).is_err() {
            member.close(self.host);
            return Err(Self::short());
        }
        all.seats.open(&mut all.links, at);
        Ok(at)
    }

    pub(super) fn thin(&mut self) {
        let mut looks = Self::LOOKS;
        while self.spare(link::Lack::Page, &mut looks).is_some() {}
    }

    fn spare(&mut self, what: link::Lack, looks: &mut u32) -> Option<u32> {
        let now = self.wire.pass.now;
        while *looks != 0 {
            *looks -= 1;
            let mut member = self.work.first()?;
            if member.own.0.0.as_ref()?.is_spare(what, now) {
                let at = member.row();
                self.over(at, app::Closed::Spare);
                if let link::Lack::Row = what {
                    self.free(at);
                    return Some(at);
                }
                let Some(left) = self.work.at(at) else {
                    return Some(at);
                };
                member = left;
                if member.own.0.0.as_mut()?.stage.left().is_none() {
                    self.clear(at);
                    return Some(at);
                }
            }
            member.touch();
        }
        None
    }

    /// takes the row of a connection that is over, now: it says its last word, and what runs on for it ends
    fn free(&mut self, at: u32) {
        if let Some(member) = self.work.at(at)
            && let (keep::Plain(Some(peer)), streams) = &mut *member.own
        {
            use crate::endpoint::link::visit::last;
            let hands = link::Hands {
                link: peer,
                all: &mut self.own.all,
                host: self.host,
                wire: self.wire,
            };
            last(hands, streams);
        }
        self.clear(at);
    }

    fn put(
        &mut self,
        at: u32,
        peer: Option<endpoint::Link<'d, A, N>>,
    ) -> Option<Row<'_, 'd, A, N>> {
        let member = self.work.at(at)?;
        let Some(peer) = peer else {
            member.close(self.host);
            let all = &mut self.own.all;
            all.seats.close(&mut all.links, at);
            return None;
        };
        member.own.0.0 = Some(peer);
        Some(member)
    }

    fn oust(&mut self, path: &A::Path) -> Option<u32> {
        use crate::endpoint::link::GRACE;
        use dope_manifold::io::Pace;
        let now = self.wire.pass.now;
        let young = <A::Pace as Pace>::READ.get().saturating_sub(GRACE.get());
        let mut last = None;
        for _ in 0..Self::LOOKS {
            use crate::app::Path as _;
            use dope::timer::Span;
            let random = self.own.all.names.random();
            let guests = &self.own.door.as_ref()?.guests;
            let at = guests[random.checked_rem(guests.len() as u64)? as usize];
            last = Some(at);
            let peer = endpoint::peer(self.work, at)?;
            let link::Stage::Shakes(limit) = peer.stage else {
                return None;
            };
            if limit.rest(now) <= Span::ms(young) || peer.own.net.road.path.is_near(path) {
                break;
            }
        }
        self.over(last?, app::Closed::Spare);
        last
    }

    /// a row for a guest, or the word to him that there is none
    pub(super) fn accept<'w>(
        &mut self,
        guest: door::Guest,
        path: A::Path,
    ) -> Result<u32, Option<door::Word<'w>>> {
        let why = match self.enter(&guest, path) {
            Ok(at) => return Ok(at),
            Err(why) => why,
        };
        let endpoint::Endpoint { door, all, .. } = &mut *self.own;
        let door = door.as_mut().ok_or(None)?;
        let at = (&all.names, self.wire.pass.now);
        let word = door.away::<<A::Host as worker::Host>::Log>(guest, &path, why, at);
        Err(Some(word))
    }

    fn enter(&mut self, guest: &door::Guest, path: A::Path) -> Result<u32, layer::Why> {
        use crate::tls::Hand;
        use dope_manifold::io::Pace;
        let now = self.wire.pass.now;
        let due = now.after(<A::Pace as Pace>::READ);
        let at = self.place(due)?;
        let purse = self.own.all.purse.at(at);
        let mut loan = purse.lend(0, Hand::COST, now);
        if loan.is_none() && self.oust(&path).is_some() {
            loan = purse.lend(0, Hand::COST, now);
        }
        let names = &mut self.own.all.names;
        let mut peer = None;
        if let (Some(door), Some(loan)) = (&mut self.own.door, loan) {
            peer = door
                .welcome(guest, path, (at, purse, loan), names, (now, due))
                .ok();
        }
        Ok(self.put(at, peer).ok_or_else(Self::short)?.row())
    }

    pub(super) fn dial(&mut self, attempt: dials::Attempt<'d, A::Path>) {
        use std::ops::ControlFlow;
        let now = self.wire.pass.now;
        let (dial, is_once) = (attempt.dial, attempt.is_once);
        if let Ok(at) = self.place(attempt.due) {
            let begun = attempt.begin(at, &mut self.own.all.names, now).ok();
            let (peer, begun) = begun.unzip();
            self.own.dials.begun(dial, at);
            if let Some(mut member) = self.put(at, peer) {
                match begun {
                    Some(Err(cause)) => self.over(at, app::Closed::Broken(cause)),
                    _ => member.call(),
                }
                return;
            }
        }
        let mut next = ControlFlow::Continue(());
        if is_once {
            use crate::app::Hold;
            let hold = Hold::new(stream::Side::Client, dial);
            next = A::closed(None, self.host, &hold, app::Closed::Spare);
        }
        self.own.dials.over(dial, None, next, now);
    }

    /// handles expired timers
    pub(super) fn expire(&mut self) {
        let now = self.wire.pass.now;
        while let Some(mut member) = self.work.late(now) {
            let at = member.row();
            let Some(peer) = &mut member.own.0.0 else {
                continue;
            };
            let until = match &peer.stage {
                link::Stage::Told(told) => told.until,
                link::Stage::Over(until, _) => *until,
                link::Stage::Shakes(_) | link::Stage::Open(_) => {
                    if peer.silence().is_past(now) {
                        self.over(at, app::Closed::Late);
                    } else {
                        peer.own.net.expire(self.wire);
                        member.call();
                    }
                    continue;
                }
            };
            if peer.stage.left().is_some() {
                member.call();
            } else if until.is_none() || until.is_past(now) {
                self.clear(at);
            } else {
                member.set(until);
            }
        }
    }

    pub(super) fn over(&mut self, at: u32, why: app::Closed<A::Error>) {
        use crate::endpoint::link::end;
        let now = self.wire.pass.now;
        let Some(mut member) = self.work.at(at) else {
            return;
        };
        let (keep::Plain(Some(peer)), streams) = &mut *member.own else {
            return;
        };
        if peer.stage.is_over() {
            return;
        }
        let opened = match &peer.stage {
            link::Stage::Open(open) => Some(open.since),
            _ => None,
        };
        let (side, dial) = (peer.own.hold.side, peer.own.hold.dial);
        if opened.is_none()
            && side == stream::Side::Server
            && let Some(door) = &mut self.own.door
        {
            let net = &mut peer.own.net;
            let place = net.road.place();
            let word = door.lost::<<A::Host as worker::Host>::Log, _>(&why, net, now);
            if let Some(word) = word {
                let _ = door.say(word, place, now, &mut self.own.all, &mut self.wire.out);
            }
        }
        let hands = link::Hands {
            link: peer,
            all: &mut self.own.all,
            host: self.host,
            wire: self.wire,
        };
        let next = end(hands, streams, why);
        let is_gone = matches!(peer.stage, link::Stage::Over(until, None) if until.is_none());
        let place = peer.own.entry.guest.take();
        if !is_gone {
            member.call();
        }
        self.pass(place);
        if side == stream::Side::Client {
            self.own.dials.over(dial, opened, next, now);
        }
        if is_gone {
            self.clear(at);
        }
    }

    fn clear(&mut self, at: u32) {
        let Some(member) = self.work.at(at) else {
            return;
        };
        if let Some(peer) = &mut member.own.0.0 {
            use crate::{endpoint::link::Own, packet::Id};
            let all = &mut self.own.all;
            let Own { net, entry, .. } = &mut peer.own;
            net.clear(&mut self.wire.out);
            let links = &mut all.links;
            all.pages.line.leave(links, at);
            all.knocks.leave(links, at);
            all.names.forget(&net.ids.peer);
            for name in net.ids.own.iter().map(Id::random).chain(entry.first) {
                all.names.retire(name);
            }
        }
        member.close(self.host);
        let all = &mut self.own.all;
        all.seats.close(&mut all.links, at);
        all.purse.leave(at);
    }

    /// frees a guest slot, the last guest moves into it
    pub(super) fn pass(&mut self, place: Option<u32>) {
        let (Some(door), Some(place)) = (&mut self.own.door, place) else {
            return;
        };
        door.guests.swap_remove(place as usize);
        if let Some(&last) = door.guests.get(place as usize)
            && let Some(peer) = endpoint::peer(self.work, last)
        {
            peer.own.entry.guest = Some(place);
        }
    }
}
