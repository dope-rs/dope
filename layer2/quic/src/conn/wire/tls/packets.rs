use crate::security::crypto::error;
use o3::mem::Rejected;
use rustls::Error;
use std::{mem, time};

use crate::security::qkdf::origin;
use crate::wire::packet::kind;
use crate::{
    conn,
    conn::wire::tls::{ciphers, keys},
    proto::recovery::numbers,
    security::crypto,
    wire::packet::{long, short},
};
use crypto::op;

#[derive(Clone, Copy)]
enum Candidate {
    Current,
    Previous,
    Next,
}

pub(in crate::conn::wire) struct Read<'key> {
    read: &'key mut keys::ReadKeys,
    write: &'key mut keys::WriteKeys,
    fails: &'key mut ciphers::Failures,
}

impl<'key> Read<'key> {
    pub(super) fn new(
        read: &'key mut keys::ReadKeys,
        write: &'key mut keys::WriteKeys,
        fails: &'key mut ciphers::Failures,
    ) -> Self {
        Self { read, write, fails }
    }

    pub(in crate::conn::wire) fn open<P: long::Buffer>(
        self,
        wire: short::Protected<P>,
        next: u64,
        now: time::Instant,
        pto: time::Duration,
        advance: bool,
    ) -> Result<crypto::Opened<P>, Rejected<P, conn::Error>> {
        if advance {
            self.read.expire(now);
        }
        let opened = self.read.current.unprotect(wire, next, |number, phase| {
            let pn = number.get();
            if phase == self.read.phase {
                (Candidate::Current, self.read.current.packet_key())
            } else if let Some(previous) = self.read.previous.as_ref()
                && self.read.first_current_pn.is_none_or(|first| pn < first)
            {
                (Candidate::Previous, previous.generation.packet_key())
            } else {
                (Candidate::Next, self.read.next.packet_key())
            }
        });
        let (key, opened) = match opened {
            Ok(opened) => opened,
            Err(rejected) => {
                let (packet, error) = rejected.into_parts();
                if matches!(error, error::Error::Decrypt(Error::DecryptError))
                    && let Err(limit) = self.fails.record()
                {
                    return Err(Rejected::new(packet, limit));
                }
                return Err(Rejected::new(packet, conn::Error::Crypto(error)));
            }
        };
        let pn = opened.number().get();
        if advance {
            let result = match key {
                Candidate::Current => self.read.try_record(pn, now, pto),
                Candidate::Previous => Ok(()),
                Candidate::Next if !self.read.can_advance() || !self.write.can_advance() => {
                    Err(ciphers::Update::Key)
                }
                Candidate::Next => self.read.promote(pn, now, pto).and_then(|()| {
                    if self.write.phase != self.read.phase {
                        self.write.advance()
                    } else {
                        Ok(())
                    }
                }),
            };
            if let Err(error) = result {
                let (_, packet, _) = opened.into_parts();
                return Err(Rejected::new(packet, error.into()));
            }
        }
        if !opened.is_valid() {
            let (_, packet, _) = opened.into_parts();
            return Err(Rejected::new(packet, conn::Error::ProtocolViolation));
        }
        Ok(opened)
    }
}

#[repr(transparent)]
pub(in crate::conn) struct Write<'key> {
    write: &'key keys::WriteKeys,
}

/// A single reserved app-key encryption operation.
#[repr(transparent)]
pub(in crate::conn) struct Permit<'key> {
    write: &'key keys::WriteKeys,
}

impl<'key> Write<'key> {
    pub(super) fn new(write: &'key keys::WriteKeys) -> Self {
        Self { write }
    }

    pub(in crate::conn) const fn is_key_phase(&self) -> bool {
        self.write.phase
    }

    /// Leaves one encryption for CONNECTION_CLOSE.
    pub(in crate::conn) fn limit(&self, packets: usize) -> usize {
        self.write.remaining().saturating_sub(1).min(packets as u64) as usize
    }

    pub(in crate::conn) fn permit(self) -> Result<Permit<'key>, error::Error> {
        self.write.begin()?;
        Ok(Permit { write: self.write })
    }
}

impl Permit<'_> {
    pub(in crate::conn) fn key(&self) -> &crypto::Key<kind::OneRtt, origin::Local, op::Seal> {
        &self.write.current
    }

    pub(in crate::conn) fn finish(self, number: &op::Protected<numbers::Sealing>) {
        self.write.finish(number.auth().full());
    }
}

const _: () = {
    assert!(mem::size_of::<Write<'_>>() == mem::size_of::<&keys::WriteKeys>());
    assert!(mem::size_of::<Permit<'_>>() == mem::size_of::<&keys::WriteKeys>());
    assert!(!mem::needs_drop::<Permit<'_>>());
};
