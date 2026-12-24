use crate::{
    app, codec,
    endpoint::{
        names,
        net::{self, open},
    },
    path, stream, tls,
};
use dope::timer;
use dope_manifold::post;
use std::{collections, ops};

/// a sent packet, kept for retransmission
#[derive(Debug)]
pub(in crate::endpoint) struct Kept {
    pub(super) page: Option<post::Held>,
    pub(super) spot: open::Spot,
    pub(super) seen: u64,
    pub(super) plain: bool,
}

/// the 1-RTT packet number space; `tls::space::Space` is the handshake one
pub(in crate::endpoint) struct Packets {
    pub(in crate::endpoint) seen: path::Seen,
    pub(in crate::endpoint) next: u64,
    trap: Trap,
    pub(super) flight: path::Flight<Kept>,
    pub(in crate::endpoint) held: u32,
    pub(super) again: collections::VecDeque<(u64, Kept)>,
    pub(in crate::endpoint) gone: Vec<stream::Id>,
    pub(in crate::endpoint) spoke: Option<timer::Tick>,
}

/// a skipped packet number, to detect optimistic ACKs (RFC 9000, 21.4)
struct Trap {
    hole: u64,
    next: u64,
}

impl Kept {
    const fn plain(page: post::Held, base: u16, frames: ops::Range<u16>) -> Self {
        Self {
            page: Some(page),
            spot: open::Spot {
                base,
                frames,
                worth: open::Worth::Keeps,
            },
            seen: 0,
            plain: true,
        }
    }

    fn open(&self, keys: &tls::Keys, number: u64, page: &mut [u8]) -> Result<(), codec::Code> {
        use crate::packet::TAG;
        let open::Spot { base, frames, .. } = &self.spot;
        let base = usize::from(*base);
        let end = usize::from(frames.end) + TAG;
        let body = usize::from(frames.start) - base;
        let plain = keys.reopen(number, &mut page[base..end], body);
        plain.ok_or(codec::Code::Internal)?;
        Ok(())
    }
}

impl Packets {
    pub(in crate::endpoint) const fn new() -> Self {
        Self {
            seen: path::Seen::NEW,
            next: 0,
            trap: Trap {
                hole: u64::MAX,
                next: 256,
            },
            flight: path::Flight::NEW,
            held: 0,
            again: collections::VecDeque::new(),
            gone: Vec::new(),
            spoke: None,
        }
    }

    pub(super) fn step(&mut self, names: &mut names::Names) {
        self.next += 1;
        if self.next == self.trap.next {
            self.next += 1;
            self.trap = Trap {
                hole: self.next - 1,
                next: self.next + 1 + names.random() % self.next,
            };
        }
    }

    pub(in crate::endpoint) fn is_short(&self) -> bool {
        !self.again.is_empty()
    }

    pub(in crate::endpoint) fn oldest(&self) -> u64 {
        let lost = self.again.iter().map(|lost| lost.0).min();
        let sent = self.flight.oldest();
        lost.into_iter().chain(sent).min().unwrap_or(self.next)
    }

    pub(in crate::endpoint) fn acked<'d, P: app::Path, I: post::Post<'d>>(
        &mut self,
        ack: &codec::Ack<'_>,
        road: &mut net::Road<'_, P>,
        wire: &mut post::Wire<'d, I>,
    ) -> Result<(), codec::Code> {
        let now = wire.pass.now;
        let top = ack.top();
        if top >= self.next {
            return Err(codec::Code::Protocol);
        }
        let net::Road {
            pace, width, notes, ..
        } = road;
        for numbers in *ack {
            if numbers.contains(&self.trap.hole) {
                return Err(codec::Code::Protocol);
            }
            if self
                .flight
                .oldest()
                .is_none_or(|first| first >= numbers.end)
            {
                break;
            }
            let mut sample = None;
            for sent in self.flight.take(numbers) {
                use crate::path::Width;
                pace.acked(&sent);
                if sent.number == top && sent.size != 0 {
                    sample = Some(sent.at);
                }
                let kept = sent.item;
                match kept.spot.worth {
                    open::Worth::Probe => {
                        width.told(sent.size, true, now);
                        pace.resize(width.now());
                    }
                    open::Worth::Note => notes.told -= 1,
                    _ if sent.size > Width::LEAST => width.heard(),
                    _ => {}
                }
                self.seen.forget(kept.seen);
                if let Some(page) = kept.page {
                    self.held -= 1;
                    wire.out.drop(page);
                }
            }
            if let Some(at) = sample {
                pace.sample(at, now.ns(), ack.delay());
            }
        }
        pace.trip.heard();
        self.lose(road, now);
        Ok(())
    }

    pub(super) fn lose<P: app::Path>(&mut self, road: &mut net::Road<'_, P>, now: timer::Tick) {
        let net::Road {
            pace, width, notes, ..
        } = &mut *road;
        let mut size = 0;
        for sent in self.flight.lost(pace.late(now.ns())) {
            match sent.item.spot.worth {
                open::Worth::Probe => {
                    pace.gone(sent.size);
                    width.told(sent.size, false, now);
                    continue;
                }
                open::Worth::Note => notes.told -= 1,
                _ => {}
            }
            pace.lost(&sent, now.ns());
            size = sent.size.max(size);
            if sent.item.page.is_some() {
                self.again.push_back((sent.number, sent.item));
            }
        }
        road.lost(size, now);
    }

    pub(super) fn due(&self, pace: &path::Pace, open: bool) -> Option<u64> {
        match self.flight.due(pace) {
            None if open => Some(self.flight.last()? + pace.trip.probe(true)),
            due => due,
        }
    }

    pub(super) fn is_passed(&self) -> bool {
        self.flight.passed().is_some()
    }

    pub(super) fn repeat(&mut self) -> Option<u16> {
        let mut sent = self.flight.iter_mut();
        let sent = sent.find(|sent| sent.item.page.is_some())?;
        let kept = &mut sent.item;
        let again = Kept {
            page: kept.page.take(),
            spot: kept.spot.clone(),
            ..*kept
        };
        self.again.push_front((sent.number, again));
        Some(sent.size)
    }

    pub(in crate::endpoint) fn refused<P>(
        &mut self,
        page: &post::Held,
        road: &mut net::Road<'_, P>,
        now: timer::Tick,
    ) {
        let mut sent = self.flight.iter_mut();
        let Some(number) = sent
            .find(|sent| sent.item.page.as_ref() == Some(page))
            .map(|sent| sent.number)
        else {
            return;
        };
        if let Some(sent) = self.flight.remove(number) {
            road.pace.gone(sent.size);
            if road.width.is_cut(sent.size, now) {
                road.pace.resize(road.width.now());
            }
            self.again.push_back((number, sent.item));
        }
    }

    pub(super) fn again<'d, I: post::Post<'d>>(
        &mut self,
        front: &open::Front<'_>,
        keys: &tls::Keys,
        spare: &mut Option<net::Page<'d>>,
        mail: &mut I,
    ) -> Result<Option<open::Open<'d>>, net::Stop> {
        while let Some((number, mut kept)) = self.again.pop_front() {
            let Some(held) = kept.page.take() else {
                continue;
            };
            let is_short = front.is_short(&kept.spot.frames);
            let mut rest = None;
            if is_short {
                rest = mail.blank().ok().or_else(|| spare.take());
            }
            let page = if is_short && rest.is_none() {
                Err(held)
            } else {
                mail.take(held)
            };
            let mut page = match page {
                Ok(page) => page,
                Err(held) => {
                    if let Some(rest) = rest {
                        mail.free(rest);
                    }
                    kept.page = Some(held);
                    self.again.push_front((number, kept));
                    use crate::endpoint::net::Block;
                    return Err(Block::Page.into());
                }
            };
            self.held -= 1;
            if !kept.plain
                && let Err(code) = kept.open(keys, number, page.get_mut())
            {
                mail.free(page);
                return Err(code.into());
            }
            let (open, more) = match &mut rest {
                Some(rest) => front.again(page, kept.spot.frames, &self.gone, rest.get_mut()),
                None => front.again(page, kept.spot.frames, &self.gone, &mut []),
            };
            if let Some(rest) = rest {
                if more == 0 {
                    mail.free(rest);
                } else {
                    self.put(number, mail.keep(rest), 0, 0..more as u16);
                }
            }
            if !open.spot.is_blank() {
                return Ok(Some(open));
            }
            mail.free(open.page);
        }
        Ok(None)
    }

    pub(super) fn moved(&mut self) {
        for sent in self.flight.iter_mut() {
            sent.size = 0;
        }
    }

    pub(super) fn put(
        &mut self,
        number: u64,
        page: post::Held,
        base: u16,
        frames: ops::Range<u16>,
    ) {
        self.held += 1;
        let kept = Kept::plain(page, base, frames);
        self.again.push_front((number, kept));
    }

    pub(in crate::endpoint) fn rekey<'d, I: post::Post<'d>>(
        &mut self,
        keys: &mut tls::Keys,
        wire: &mut post::Wire<'d, I>,
    ) {
        let Some(old) = keys.old(wire.pass.now.ns()) else {
            return;
        };
        let lost = self.again.iter_mut().map(|(number, kept)| (*number, kept));
        let sent = self.flight.iter_mut();
        let sent = sent.map(|sent| (sent.number, &mut sent.item));
        for (number, kept) in lost.chain(sent) {
            let Some(held) = &kept.page else { continue };
            if number >= old || kept.plain {
                continue;
            }
            let Some(page) = wire.out.edit(held) else {
                return;
            };
            kept.plain = kept.open(keys, number, page.get_mut()).is_ok();
        }
        keys.settle();
    }

    pub(in crate::endpoint) fn clear<'d, I: post::Post<'d>>(&mut self, mail: &mut I) {
        let sent = self.flight.drain().filter_map(|sent| sent.item.page);
        let lost = self.again.drain(..).filter_map(|lost| lost.1.page);
        for page in sent.chain(lost) {
            mail.drop(page);
        }
        self.held = 0;
    }
}
