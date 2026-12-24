use crate::{codec, packet, path, stream, tls};
use dope::timer;
use dope_sys::ring;
use dope_tls::rustls::quic;
use std::{collections, mem, ops};

pub(super) struct Input {
    come: stream::Come,
    /// bytes TLS has read, kept until `done`
    read: usize,
    pub(super) ready: bool,
}

impl Input {
    const WINDOW: u32 = 65_536;
    pub(super) const NEW: Self = Self {
        come: stream::Come::new(Self::WINDOW),
        read: 0,
        ready: false,
    };

    pub(super) fn hear(
        &mut self,
        offset: codec::Varint,
        bytes: &[u8],
        room: usize,
        now: timer::Tick,
    ) -> Result<Result<usize, ring::Full>, crate::Error> {
        use crate::stream::News;
        let heard = self.come.hear(offset, bytes, false);
        let (news, _) = heard.or(Err(crate::Error::Wire(codec::Code::Crypto, 6)))?;
        if news == News::Old {
            return Ok(Ok(room));
        }
        let most = self.come.held().saturating_add(room);
        let kept = self.come.keep(offset.get(), bytes, room, now);
        Ok(kept.map(|more| {
            self.ready |= more;
            most - self.come.held()
        }))
    }

    pub(super) fn held(&self) -> usize {
        self.come.held()
    }

    pub(super) fn quit(&mut self) {
        self.come.quit();
    }

    pub(super) fn read(
        &mut self,
        tls: &mut quic::Connection,
        level: quic::Space,
    ) -> Result<(), crate::Error> {
        let front = &self.come.front()[self.read..];
        let count = front.len();
        if let Err(cause) = tls.read_hs_in_space(front, level) {
            use dope_tls::rustls::AlertDescription;
            let alert = tls.alert().unwrap_or(AlertDescription::InternalError);
            self.read = 0;
            return Err(crate::Error::Tls(cause, alert.into()));
        }
        self.read += count;
        self.ready = false;
        Ok(())
    }

    /// drops what TLS has read
    pub(super) fn done(&mut self) {
        self.come.take(mem::take(&mut self.read), None);
        self.come.grant(Self::WINDOW);
    }
}

pub(super) struct Output {
    pub(super) bytes: Vec<u8>,
    sent: u32,
    again: collections::VecDeque<ops::Range<u32>>,
    probes: u8,
}

impl Output {
    fn is_empty(&self) -> bool {
        self.again.is_empty() && self.sent as usize == self.bytes.len()
    }

    fn write(&mut self, out: &mut codec::Writer<'_>) -> Option<ops::Range<u32>> {
        let rest = self.sent..self.bytes.len() as u32;
        let run = self.again.front().cloned().unwrap_or(rest);
        let offset = codec::Varint::from(run.start);
        let room = out.room().saturating_sub(1 + offset.size());
        let count = run.len().min(codec::Varint::fit(room));
        let stop = run.start + count as u32;
        if count != 0 {
            let bytes = &self.bytes[run.start as usize..stop as usize];
            codec::Frame::Crypto { offset, bytes }.write(out).ok()?;
            match self.again.front_mut() {
                Some(front) if stop < run.end => front.start = stop,
                Some(_) => drop(self.again.pop_front()),
                None => self.sent = stop,
            }
        } else if self.probes > 0 {
            codec::Frame::Ping.write(out).ok()?;
        } else {
            return None;
        }
        self.probes = self.probes.saturating_sub(1);
        Some(run.start..stop)
    }
}

/// an Initial or Handshake packet number space; `net::Packets` is the 1-RTT one
pub(super) struct Space {
    keys: quic::Keys,
    seen: path::Seen,
    pub(super) flight: path::Flight<ops::Range<u32>>,
    next: u64,
    copy: bool,
    /// whether an ACK resets the probe backoff (RFC 9002, 6.2.1)
    heals: bool,
    pub(super) input: Input,
    pub(super) output: Output,
}

/// what to put in a packet
#[derive(Clone, Copy)]
pub(super) enum What {
    All(timer::Tick),
    Ack(timer::Tick),
    Close(u16),
}

/// a packet before sealing
pub(super) struct Bare {
    pub(super) size: usize,
    pub(super) item: Option<ops::Range<u32>>,
    body: usize,
}

impl Space {
    const LENGTH: usize = 2;

    pub(super) const fn new(keys: quic::Keys, heals: bool) -> Self {
        Self {
            keys,
            seen: path::Seen::NEW,
            flight: path::Flight::NEW,
            next: 0,
            copy: false,
            heals,
            input: Input::NEW,
            output: Output {
                bytes: Vec::new(),
                sent: 0,
                again: collections::VecDeque::new(),
                probes: 0,
            },
        }
    }

    pub(super) fn held(&self) -> usize {
        self.input.held() + self.output.bytes.capacity()
    }

    pub(super) fn packet(
        &mut self,
        (bytes, at): (&mut [u8], usize),
        (pace, now): (&mut path::Pace, timer::Tick),
        mut room: usize,
    ) -> Result<tls::Got, crate::Error> {
        use crate::codec::Reader;
        let keys = &self.keys.remote;
        let Some(mask) = packet::Mask::unmask(&*keys.header, bytes, at, self.seen.next()) else {
            return Ok(tls::Got::Junk);
        };
        let Some(body) = mask.open(&*keys.packet, bytes) else {
            return Ok(tls::Got::Junk);
        };
        if mask.first & 0x0c != 0 || body.is_empty() {
            return Err(codec::Code::Protocol.into());
        }
        if !self.seen.is_new(mask.number) {
            self.copy = true;
            return Ok(tls::Got::Junk);
        }
        let mut input = Reader::new(&bytes[body]);
        let mut asks = false;
        while !input.is_empty() {
            let frame = codec::Frame::early(&mut input)?;
            asks |= frame.is_asking();
            match frame {
                codec::Frame::Ack(ack) => self.acked(ack, pace, now.ns())?,
                codec::Frame::Crypto { offset, bytes } => {
                    let Ok(left) = self.input.hear(offset, bytes, room, now)? else {
                        return Ok(tls::Got::Junk);
                    };
                    room = left;
                }
                codec::Frame::Close { app, code, reason } => {
                    let reason = reason.to_vec();
                    return Ok(tls::Got::Close { app, code, reason });
                }
                _ => {}
            }
        }
        self.seen.note(mask.number, asks, now);
        Ok(tls::Got::Fine)
    }

    fn acked(
        &mut self,
        ack: codec::Ack<'_>,
        pace: &mut path::Pace,
        now: u64,
    ) -> Result<(), crate::Error> {
        let top = ack.top();
        if top >= self.next {
            return Err(crate::Error::Wire(codec::Code::Protocol, 2));
        }
        for numbers in ack {
            for sent in self.flight.take(numbers) {
                pace.acked(&sent);
                if sent.number == top {
                    pace.sample(sent.at, now, 0);
                }
            }
        }
        if self.heals {
            pace.trip.heard();
        }
        self.lose(pace, now);
        Ok(())
    }

    pub(super) fn lose(&mut self, pace: &mut path::Pace, now: u64) {
        for sent in self.flight.lost(pace.late(now)) {
            pace.lost(&sent, now);
            if !sent.item.is_empty() {
                self.output.again.push_back(sent.item);
            }
        }
    }

    pub(super) fn is_open(&self) -> bool {
        self.is_asking() || !self.flight.is_empty()
    }

    pub(super) fn repeat(&mut self) {
        self.output.probes = 2;
        if self.output.is_empty()
            && let Some(sent) = self.flight.iter_mut().find(|sent| !sent.item.is_empty())
        {
            self.output.again.push_back(mem::take(&mut sent.item));
        }
    }

    pub(super) fn clear(&mut self, pace: &mut path::Pace) {
        for sent in self.flight.drain() {
            pace.gone(sent.size);
        }
    }

    pub(super) fn retry(&mut self, keys: quic::Keys, pace: &mut path::Pace) {
        self.clear(pace);
        self.keys = keys;
        self.output.sent = 0;
        self.output.again.clear();
        self.output.probes = 0;
    }

    pub(super) const fn is_new(&self) -> bool {
        self.seen.next() == 0
    }

    pub(super) const fn is_owed(&self) -> bool {
        self.seen.is_owed() || self.copy
    }

    pub(super) fn is_asking(&self) -> bool {
        self.output.probes > 0 || !self.output.is_empty()
    }

    pub(super) fn is_ready(&self, what: What) -> bool {
        match what {
            What::All(_) => self.is_asking() || self.is_owed(),
            What::Ack(_) => self.is_owed(),
            What::Close(_) => true,
        }
    }

    pub(super) fn draft(
        &mut self,
        (to, from): (&packet::Cid, &packet::Cid),
        token: Option<&[u8]>,
        page: &mut [u8],
        what: What,
    ) -> Option<Bare> {
        let end = page.len().checked_sub(packet::TAG)?;
        let mut head = codec::Writer::new(&mut page[..end]);
        let first = if token.is_some() { 0xc3 } else { 0xe3 };
        head.put(&[first, 0, 0, 0, 1]).ok()?;
        for id in [to, from] {
            head.byte(id.as_ref().len() as u8).ok()?;
            head.put(id.as_ref()).ok()?;
        }
        if let Some(token) = token {
            head.block(token).ok()?;
        }
        let body = head.at() + Self::LENGTH + packet::NUMBER;
        let limit = end.min(body + 0x3fff - packet::NUMBER - packet::TAG);
        let mut out = codec::Writer::new(page.get_mut(body..limit)?);
        let mut item = None;
        match what {
            What::Close(code) => {
                let close = codec::Frame::Close {
                    app: false,
                    code: code.into(),
                    reason: &[],
                };
                close.write(&mut out).ok()?;
            }
            What::All(now) | What::Ack(now) => {
                if self.seen.write(&mut out, now).is_some() {
                    self.copy = false;
                }
                if let What::All(_) = what {
                    item = self.output.write(&mut out);
                }
            }
        }
        (out.at() > 0).then_some(Bare {
            size: body + out.at() + packet::TAG,
            item,
            body,
        })
    }

    pub(super) fn seal(
        &mut self,
        page: &mut [u8],
        bare: Bare,
        charge: usize,
        what: What,
    ) -> Result<(), codec::Code> {
        let size = page.len();
        let body = bare.body;
        let number = body - packet::NUMBER;
        let length = codec::Varint::from((size - number) as u16).wide();
        let length: [u8; Self::LENGTH] = length.ok_or(codec::Code::Internal)?;
        page[number - Self::LENGTH..number].copy_from_slice(&length);
        page[number..body].copy_from_slice(&(self.next as u32).to_be_bytes());
        page[bare.size - packet::TAG..size - packet::TAG].fill(0);
        let keys = &self.keys.local;
        packet::Mask::seal((&*keys.header, &*keys.packet), self.next, page, body)?;
        if let (Some(run), What::All(now)) = (bare.item, what) {
            self.flight.push(self.next, now.ns(), charge as u16, run);
        }
        self.next += 1;
        Ok(())
    }
}
