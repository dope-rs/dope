use crate::{codec, tls};
use dope_tls::rustls::quic;

/// 1-RTT keys and key updates (RFC 9001, 6); times in nanoseconds
pub(crate) struct Keys {
    local: quic::DirectionalKeys,
    remote: quic::DirectionalKeys,
    past: Option<Past>,
    next: quic::PacketKeySet,
    later: quic::Secrets,
    phase: u8,
    write: Write,
    read: Read,
}

struct Past {
    keys: quic::PacketKeySet,
    until: Option<u64>,
}

struct Write {
    start: u64,
    end: u64,
    sent: u64,
    due: u64,
    limit: u64,
}

struct Read {
    first: u64,
    floor: u64,
    left: u64,
}

impl Keys {
    pub(crate) fn new(keys: quic::Keys, mut later: quic::Secrets) -> Self {
        let limit = keys.local.packet.confidentiality_limit();
        let left = keys.remote.packet.integrity_limit();
        Self {
            local: keys.local,
            remote: keys.remote,
            past: None,
            next: later.next_packet_keys(),
            later,
            phase: 0,
            write: Write {
                start: 0,
                end: 0,
                sent: 0,
                due: limit,
                limit,
            },
            read: Read {
                first: 0,
                floor: 0,
                left,
            },
        }
    }

    fn turn(&mut self) {
        use std::mem::replace;
        let next = replace(&mut self.next, self.later.next_packet_keys());
        let keys = quic::PacketKeySet {
            local: replace(&mut self.local.packet, next.local),
            remote: replace(&mut self.remote.packet, next.remote),
        };
        self.past = Some(Past { keys, until: None });
        self.phase ^= 4;
        let write = &mut self.write;
        write.start = write.end;
        write.sent = 0;
        write.due = write.limit;
    }

    pub(crate) fn open(
        &mut self,
        packet: &mut [u8],
        next: u64,
        now: u64,
    ) -> Result<Option<tls::Opened>, codec::Code> {
        use crate::packet::SHORT;
        let Some(mask) = crate::packet::Mask::unmask(&*self.remote.header, packet, SHORT, next)
        else {
            return Ok(None);
        };
        let number = mask.number;
        let is_now = mask.first & 4 == self.phase;
        let (key, turned) = match &self.past {
            _ if is_now => (&self.remote.packet, false),
            None => (&self.next.remote, true),
            Some(past) if number < self.read.first && past.until.is_none_or(|at| now < at) => {
                (&past.keys.remote, false)
            }
            Some(_) => return Ok(None),
        };
        let read = &mut self.read;
        let Some(frames) = mask.open(&**key, packet) else {
            if read.left <= 1 {
                return Err(codec::Code::Aead);
            }
            read.left -= 1;
            return Ok(None);
        };
        if mask.first & 0x18 != 0 || frames.is_empty() {
            return Err(codec::Code::Protocol);
        }
        let is_first = turned || is_now && read.first == u64::MAX;
        if is_first {
            if number < next {
                return Err(codec::Code::Keys);
            }
            read.first = number;
            read.floor = next;
            if turned {
                self.turn();
            }
        } else if !is_now {
            read.floor = read.floor.max(number + 1);
        } else if number < read.first {
            if number < read.floor {
                return Err(codec::Code::Keys);
            }
            read.first = number;
        }
        Ok(Some(tls::Opened {
            number,
            frames,
            is_first,
        }))
    }

    pub(crate) const fn end(&mut self, until: u64) {
        if let Some(past) = &mut self.past {
            past.until = Some(until);
        }
    }

    pub(crate) fn seal(
        &mut self,
        number: u64,
        packet: &mut [u8],
        body: usize,
    ) -> Result<(), codec::Code> {
        if self.write.sent >= self.write.due {
            self.spent()?;
        }
        let first = packet.first_mut().ok_or(codec::Code::Internal)?;
        *first = *first & !4 | self.phase;
        let keys = &self.local;
        crate::packet::Mask::seal((&*keys.header, &*keys.packet), number, packet, body)?;
        self.write.sent += 1;
        self.write.end = number + 1;
        Ok(())
    }

    /// the key is due for an update, or used up
    #[cold]
    fn spent(&mut self) -> Result<(), codec::Code> {
        if self.write.sent >= self.write.limit {
            return Err(codec::Code::Aead);
        }
        if self.past.is_none() {
            self.turn();
            self.read.first = u64::MAX;
        }
        Ok(())
    }

    pub(crate) fn reopen<'a>(
        &self,
        number: u64,
        packet: &'a mut [u8],
        body: usize,
    ) -> Option<&'a [u8]> {
        use crate::packet::{NUMBER, TAG};
        let key = if number >= self.write.start {
            &self.local.packet
        } else {
            &self.past.as_ref()?.keys.local
        };
        let (head, rest) = packet.split_at_mut_checked(body)?;
        let (front, low) = head.split_last_chunk_mut::<NUMBER>()?;
        let sample = rest.first_chunk::<TAG>()?;
        self.local
            .header
            .decrypt_in_place(sample, front.first_mut()?, low)
            .ok()?;
        key.decrypt_in_place(number, head, rest).ok()
    }

    pub(crate) const fn acked(&mut self, top: u64) {
        if top >= self.write.start && top < self.write.end {
            self.write.due = self.write.limit / 2;
        }
    }

    pub(crate) const fn is_past(&self) -> bool {
        self.past.is_some()
    }

    pub(crate) fn due(&self) -> Option<u64> {
        self.past.as_ref()?.until
    }

    pub(crate) fn old(&self, now: u64) -> Option<u64> {
        self.due()
            .filter(|&at| at <= now)
            .map(|_at| self.write.start)
    }

    pub(crate) fn settle(&mut self) {
        self.past = None;
    }
}
