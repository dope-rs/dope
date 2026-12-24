use crate::{codec, packet, path, tls, tls::space};
use dope::timer;
use dope_tls::rustls::{self, quic};

/// the Initial and Handshake packet number spaces (RFC 9000, 12.3)
pub(crate) struct Spaces {
    pub(super) first: Option<packet::Cid>,
    pub(super) retry: Option<packet::Cid>,
    token: Vec<u8>,
    suite: quic::Suite,
    pub(super) initial: Option<space::Space>,
    pub(super) hand: Option<space::Space>,
    last: Option<u64>,
}

#[derive(Default)]
struct Datagram {
    size: usize,
    asks: bool,
    hand: bool,
}

impl Spaces {
    pub(super) fn new(suite: quic::Suite, first: &packet::Cid, side: rustls::Side) -> Self {
        let keys = suite.keys(first.as_ref(), side, quic::Version::V1);
        Self {
            first: (side == rustls::Side::Client).then_some(*first),
            retry: None,
            token: Vec::new(),
            suite,
            initial: Some(space::Space::new(keys, side == rustls::Side::Server)),
            hand: None,
            last: None,
        }
    }

    pub(crate) fn packet(
        &mut self,
        level: packet::Level,
        (bytes, at): (&mut [u8], usize),
        (pace, now): (&mut path::Pace, timer::Tick),
        room: usize,
    ) -> Result<tls::Got, crate::Error> {
        let group = match level {
            packet::Level::Initial => self.initial.as_mut(),
            packet::Level::Hand => self.hand.as_mut(),
            packet::Level::Early => None,
        };
        let Some(group) = group else {
            return Ok(tls::Got::Junk);
        };
        let got = group.packet((bytes, at), (&mut *pace, now), room)?;
        if level == packet::Level::Hand && self.first.is_none() && got != tls::Got::Junk {
            self.discard(pace);
        }
        Ok(got)
    }

    pub(super) fn held(&self) -> usize {
        self.each().map(space::Space::held).sum()
    }

    pub(crate) fn is_owed(&self) -> bool {
        self.each().any(space::Space::is_owed)
    }

    pub(crate) fn is_asking(&self) -> bool {
        self.each().any(space::Space::is_asking)
    }

    pub(crate) fn write(
        &mut self,
        ids: (&packet::Cid, &packet::Cid),
        page: &mut [u8],
        asks: bool,
        pace: &mut path::Pace,
        now: timer::Tick,
    ) -> Result<Option<usize>, codec::Code> {
        let what = if asks {
            space::What::All(now)
        } else {
            space::What::Ack(now)
        };
        let datagram = self.emit(ids, page, what)?;
        if datagram.size == 0 {
            return Ok(None);
        }
        pace.left(datagram.size as u16, datagram.asks);
        if datagram.asks {
            self.last = Some(now.ns());
        }
        if datagram.hand && self.first.is_some() {
            self.discard(pace);
        }
        Ok(Some(datagram.size))
    }

    pub(crate) fn due(&self, pace: &path::Pace) -> Option<u64> {
        let lost = self.each().filter_map(|group| group.flight.due(pace)).min();
        let asks = self.first.is_some() || self.each().any(space::Space::is_open);
        let last = if asks { self.last } else { None };
        lost.or_else(|| Some(last? + pace.trip.probe(false)))
    }

    pub(crate) fn expire(&mut self, pace: &mut path::Pace, now: u64) {
        let mut is_lost = false;
        for group in self.initial.iter_mut().chain(&mut self.hand) {
            if group.flight.due(pace).is_some_and(|at| at <= now) {
                group.lose(pace, now);
                is_lost = true;
            }
        }
        if is_lost {
            return;
        }
        pace.trip.again();
        let mut is_asked = false;
        for group in self.initial.iter_mut().chain(&mut self.hand) {
            if group.is_open() {
                group.repeat();
                is_asked = true;
            }
        }
        if !is_asked && let Some(group) = self.hand.as_mut().or(self.initial.as_mut()) {
            group.repeat();
        }
    }

    pub(crate) fn confirm(&mut self, pace: &mut path::Pace) {
        self.discard(pace);
        if let Some(mut hand) = self.hand.take() {
            hand.clear(pace);
            pace.trip.heard();
        }
        self.last = None;
    }

    pub(crate) fn is_new(&self) -> bool {
        let initial = self.initial.as_ref();
        self.first.is_some() && initial.is_some_and(space::Space::is_new)
    }

    pub(crate) const fn has_token(&self) -> bool {
        self.retry.is_some()
    }

    pub(crate) fn retry(&mut self, from: &packet::Cid, token: &[u8], pace: &mut path::Pace) {
        let version = quic::Version::V1;
        let keys = self
            .suite
            .keys(from.as_ref(), rustls::Side::Client, version);
        if let Some(initial) = &mut self.initial {
            initial.retry(keys, pace);
        }
        self.token = token.to_vec();
        self.retry = Some(*from);
        self.last = None;
        pace.trip.heard();
    }

    pub(crate) fn close(
        &mut self,
        ids: (&packet::Cid, &packet::Cid),
        code: u16,
        page: &mut [u8],
    ) -> usize {
        let datagram = self.emit(ids, page, space::What::Close(code));
        datagram.unwrap_or_default().size
    }

    fn each(&self) -> impl Iterator<Item = &space::Space> {
        self.initial.iter().chain(&self.hand)
    }

    fn discard(&mut self, pace: &mut path::Pace) {
        if let Some(mut initial) = self.initial.take() {
            initial.clear(pace);
            pace.trip.heard();
        }
    }

    fn emit(
        &mut self,
        ids: (&packet::Cid, &packet::Cid),
        page: &mut [u8],
        what: space::What,
    ) -> Result<Datagram, codec::Code> {
        use crate::path::Width;
        let least = usize::from(Width::LEAST);
        let client = self.first.is_some();
        let mut initial = None;
        if let Some(group) = &mut self.initial
            && group.is_ready(what)
        {
            let is_wide = matches!(what, space::What::All(_)) && group.is_asking();
            if page.len() < least && (client || is_wide) {
                return Ok(Datagram::default());
            }
            initial = group.draft(ids, Some(&self.token), page, what);
        }
        let at = initial.as_ref().map_or(0, |part| part.size);
        let mut hand = None;
        if let Some(group) = &mut self.hand
            && group.is_ready(what)
        {
            hand = group.draft(ids, None, &mut page[at..], what);
        }
        let mut size = at + hand.as_ref().map_or(0, |part| part.size);
        let first = initial.as_ref().is_some_and(|part| part.item.is_some());
        let second = hand.as_ref().is_some_and(|part| part.item.is_some());
        if initial.is_some() && (client || first) {
            size = size.max(least);
        }
        let datagram = Datagram {
            size,
            asks: first || second,
            hand: hand.is_some(),
        };
        if let (Some(group), Some(part)) = (&mut self.initial, initial) {
            let end = if datagram.hand { at } else { size };
            let charge = if second { at } else { size };
            group.seal(&mut page[..end], part, charge, what)?;
        }
        if let (Some(group), Some(part)) = (&mut self.hand, hand) {
            let charge = if first { size - at } else { size };
            group.seal(&mut page[at..size], part, charge, what)?;
        }
        Ok(datagram)
    }
}
