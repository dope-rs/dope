use crate::{
    app,
    endpoint::{link, net, rows},
    packet,
};
use dope_manifold::{io, keep, post};
use dope_sys::socket::addr;

/// result of a connection's turn
enum Visit<E> {
    Fine,
    /// the socket's queue is full
    Full,
    Over(u32, app::Closed<E>),
}

pub(super) struct Turn<'a, 'd, A: app::App<'d>, I, const N: usize, const ROWS: u32> {
    pub(super) rows: rows::Rows<'a, 'd, A, I, N, ROWS>,
}

impl<'d, A, I, const N: usize, const ROWS: u32> Turn<'_, 'd, A, I, N, ROWS>
where
    A: app::App<'d>,
    I: post::Post<'d>,
{
    pub(super) fn packet(&mut self, from: addr::Internet, bytes: &mut [u8]) {
        use crate::app::Path;
        let Some((path, at)) = <A::Path as Path>::read(from, bytes) else {
            return self.junk();
        };
        let bytes = &mut bytes[at..];
        let came = bytes.len();
        match packet::Head::short(bytes) {
            Some(id) => self.short(path, id, (bytes, came)),
            None => self.long(path, bytes),
        }
    }

    #[cold]
    fn junk(&mut self) {
        if let Some(tally) = A::tally(self.rows.host) {
            tally.junk += 1;
        }
    }

    fn short(&mut self, path: A::Path, id: packet::Id, (bytes, mut came): (&mut [u8], usize)) {
        let rows::Rows {
            own,
            work,
            host,
            wire,
        } = &mut self.rows;
        let Some(at) = own.all.names.own(id) else {
            let head = packet::Head::Short { id };
            self.stranger(&head, bytes, path);
            return;
        };
        let Some(mut member) = work.at(at) else {
            return;
        };
        let wake = member.wake(wire.wake());
        let (keep::Plain(Some(peer)), streams) = &mut *member.own else {
            return;
        };
        let ours = &mut peer.own;
        wire.pass.purse = ours.purse;
        let away = match ours.net.road.hear(&path, ours.hold.side, &mut came) {
            net::Arrival::Home => None,
            net::Arrival::Refuse => return,
            net::Arrival::Away => {
                let mut budget = net::Budget::Owed(0);
                budget.earn(came);
                Some(net::Place { path, budget })
            }
        };
        let got = match &mut peer.stage {
            link::Stage::Open(open) => {
                use crate::endpoint::link::short::hear;
                let mut seat = link::Seat {
                    core: link::Core {
                        open,
                        own: ours,
                        all: &mut own.all,
                        host,
                        wire: *wire,
                    },
                    table: &mut peer.table,
                    streams,
                    window: &mut own.window,
                    wake,
                };
                hear(&mut seat, id, bytes, away)
            }
            link::Stage::Told(told) => {
                told.heard += 1;
                Ok(link::Verdict::Heard)
            }
            link::Stage::Shakes(_) | link::Stage::Over(..) => Ok(link::Verdict::Junk),
        };
        match got {
            Ok(link::Verdict::Junk) => self.junk(),
            Ok(_) => member.call(),
            Err(how) => self.rows.over(at, how.into()),
        }
    }

    fn long(&mut self, path: A::Path, mut rest: &mut [u8]) {
        let mut came = rest.len();
        while !rest.is_empty() {
            let Some(head) = packet::Head::read(rest) else {
                return self.junk();
            };
            let end = match &head {
                packet::Head::Short { id } => return self.short(path, *id, (rest, came)),
                packet::Head::Long { body, .. } => body.end,
                _ => rest.len(),
            };
            let row = self.rows.own.all.names.find(&path, &head);
            let Some(at) = row.or_else(|| self.stranger(&head, rest, path)) else {
                return;
            };
            let (this, next) = rest.split_at_mut(end);
            rest = next;
            let rows::Rows {
                own,
                work,
                host,
                wire,
            } = &mut self.rows;
            let Some(mut member) = work.at(at) else {
                return;
            };
            let Some(peer) = &mut member.own.0.0 else {
                return;
            };
            let ours = &mut peer.own;
            wire.pass.purse = ours.purse;
            if let net::Arrival::Refuse = ours.net.road.hear(&path, ours.hold.side, &mut came) {
                return;
            }
            let mut got = Ok(link::Verdict::Junk);
            match &mut peer.stage {
                link::Stage::Shakes(_) | link::Stage::Open(_) => {
                    use crate::endpoint::link::long::hear;
                    let mut hands = link::Hands {
                        link: peer,
                        all: &mut own.all,
                        host,
                        wire: *wire,
                    };
                    got = hear(&mut hands, &head, this);
                }
                link::Stage::Told(told) => {
                    told.heard += 1;
                    got = Ok(link::Verdict::Heard);
                }
                link::Stage::Over(..) => {}
            }
            match got {
                Ok(link::Verdict::Junk) => self.junk(),
                Ok(link::Verdict::Heard) => {
                    let mut place = None;
                    if let link::Stage::Open(_) = peer.stage {
                        place = peer.own.entry.guest.take();
                    }
                    member.call();
                    self.rows.pass(place);
                }
                Ok(link::Verdict::Knock) => {
                    let all = &mut own.all;
                    all.knocks.wait(&mut all.links, at);
                    member.call();
                }
                Err(how) => self.rows.over(at, how.into()),
            }
        }
    }

    /// a packet that no connection takes: it makes one, or its sender hears why not
    #[cold]
    fn stranger(&mut self, head: &packet::Head, bytes: &[u8], path: A::Path) -> Option<u32> {
        let id = match head {
            packet::Head::Short { id } => Some(*id),
            _ => None,
        };
        if id.is_some()
            && let Some(row) = self.told(bytes)
        {
            self.rows.over(row, app::Closed::Reset);
            return None;
        }
        let now = self.rows.wire.pass.now;
        let own = &mut *self.rows.own;
        let knock = match &own.door {
            Some(door) => door.knock(head, bytes, (&path, now), &mut own.all),
            None => Err(None),
        };
        let word = match knock.and_then(|guest| self.rows.accept(guest, path)) {
            Ok(at) => return Some(at),
            Err(word) => word,
        };
        let rows::Rows {
            own, host, wire, ..
        } = &mut self.rows;
        let mut is_told = false;
        if let (Some(door), Some(word)) = (&mut own.door, word) {
            // never more than he has sent
            let budget = net::Budget::Owed(bytes.len() as u32);
            let place = net::Place { path, budget };
            let said = door.say(word, place, now, &mut own.all, &mut wire.out);
            is_told = said.is_ok();
        }
        if let Some(tally) = A::tally(host) {
            let is_stray = id.is_some_and(|id| !own.all.names.worker.is_mine(id));
            tally.resets += u64::from(id.is_some() && is_told);
            tally.junk += u64::from(!is_told);
            tally.stray += u64::from(is_stray);
        }
        None
    }

    fn told(&mut self, bytes: &[u8]) -> Option<u32> {
        use crate::endpoint;
        let token = bytes.last_chunk()?;
        let at = self.rows.own.all.names.told(token)?;
        let peer = endpoint::peer(self.rows.work, at)?;
        peer.own.net.ids.peer.is_reset(token).then_some(at)
    }

    pub(super) fn flush(&mut self) -> Result<(), io::Step> {
        use dope_manifold::io::Pace;
        let rows = &mut self.rows;
        let now = rows.wire.pass.now;
        rows.own.cut = false;
        rows.own.all.resets = 0;
        if rows.own.all.pages.spare.is_none() {
            rows.own.all.pages.spare = rows.wire.out.blank().ok();
        }
        rows.expire();
        while rows.own.all.purse.is_short()
            && let Some(at) = rows.own.all.purse.next(now, <A::Pace as Pace>::READ)
        {
            rows.over(at, app::Closed::Spare);
        }
        while rows.own.dials.due.is_past(now) {
            let random = rows.own.all.names.random() as u32;
            if let Some(attempt) = rows.own.dials.late(now, random) {
                rows.dial(attempt);
            }
        }
        self.sign();
        let mut why = None;
        let mut count = self.rows.work.waits();
        loop {
            let first = self.dry();
            if first.is_none() {
                if count == 0 {
                    break;
                }
                count -= 1;
            }
            match self.visit(first) {
                Some(Visit::Fine) => {}
                Some(Visit::Over(at, why)) => self.rows.over(at, why),
                Some(Visit::Full) => {
                    why = Some(io::Step::Room);
                    break;
                }
                None => break,
            }
        }
        if self.rows.wire.out.left() == 0 {
            self.rows.thin();
        }
        let all = &self.rows.own.all;
        if why.is_none() && (self.rows.work.waits() != 0 || !all.knocks.is_empty()) {
            why = Some(io::Step::Spent);
        } else if !all.pages.line.is_empty() {
            why = Some(io::Step::Room);
        }
        why.map_or(Ok(()), Err)
    }

    fn dry(&mut self) -> Option<u32> {
        if self.rows.wire.out.left() == 0 {
            return None;
        }
        let all = &mut self.rows.own.all;
        all.pages.line.next(&mut all.links)
    }

    fn visit(&mut self, first: Option<u32>) -> Option<Visit<A::Error>> {
        let rows::Rows {
            own,
            work,
            host,
            wire,
        } = &mut self.rows;
        let mut member = match first {
            Some(at) => work.at(at)?,
            None => work.ready()?,
        };
        let wake = member.wake(wire.wake());
        let (keep::Plain(peer), streams) = &mut *member.own;
        let peer = peer.as_mut()?;
        wire.pass.purse = peer.own.purse;
        let next = if let link::Stage::Open(open) = &mut peer.stage {
            use crate::endpoint::link::visit::visit;
            let all = &mut own.all;
            let mut seat = link::Seat {
                core: link::Core {
                    open,
                    own: &mut peer.own,
                    all,
                    host,
                    wire: *wire,
                },
                table: &mut peer.table,
                streams,
                window: &mut own.window,
                wake,
            };
            visit(&mut seat).map_err(app::Closed::from)
        } else {
            use crate::endpoint::link::visit::{last, shakes};
            let mut hands = link::Hands {
                link: peer,
                all: &mut own.all,
                host,
                wire: *wire,
            };
            match &hands.link.stage {
                link::Stage::Shakes(_) => shakes(&mut hands).map_err(app::Closed::from),
                _ => Ok(last(hands, streams)),
            }
        };
        let next = match next {
            Ok(next) => next,
            Err(why) => return Some(Visit::Over(member.row(), why)),
        };
        member.set(next.due);
        let is_full = next.dry && wire.out.left() != 0;
        if next.more || is_full {
            member.call();
        }
        if is_full {
            return Some(Visit::Full);
        }
        if next.dry {
            let all = &mut own.all;
            all.pages.line.wait(&mut all.links, member.row());
        }
        Some(Visit::Fine)
    }

    fn sign(&mut self) {
        let rows::Rows {
            own,
            work,
            host,
            wire,
        } = &mut self.rows;
        while let Some(at) = own.all.knocks.last(&mut own.all.links) {
            use crate::endpoint::link::long::shake;
            let Some(mut member) = work.at(at) else {
                continue;
            };
            let Some(peer) = &mut member.own.0.0 else {
                continue;
            };
            if peer.stage.is_over() || !peer.own.net.crypto.is_waiting() {
                continue;
            }
            let mut hands = link::Hands {
                link: peer,
                all: &mut own.all,
                host,
                wire: *wire,
            };
            let door = own.door.as_ref().map(|door| &door.tls);
            match shake(&mut hands, door) {
                Ok(()) => member.call(),
                Err(why) => self.rows.over(at, why.into()),
            }
            return;
        }
    }
}
