use std::time;

use crate::wire::packet::header::{self, widths};

use crate::{
    conn,
    wire::{frame, stream::Initiator},
};
use conn::wire::path::local;

pub(in crate::conn) mod record;

#[derive(Clone, Copy)]
pub(super) struct PacketCid<'a> {
    pub(super) routed: Option<local::Key>,
    pub(super) bytes: &'a [u8],
    pub(super) pto: time::Duration,
}

#[derive(Clone, Copy)]
pub(in crate::conn) struct PacketMeta {
    identity: Identity,
    pub(in crate::conn) now: time::Instant,
}

impl PacketMeta {
    pub(super) const fn new(kind: PacketKind, pn: header::Number, now: time::Instant) -> Self {
        Self {
            identity: Identity::new(kind, pn),
            now,
        }
    }

    pub(in crate::conn) fn epoch(&self) -> conn::Epoch {
        self.kind().epoch()
    }

    pub(super) fn kind(&self) -> PacketKind {
        PacketKind((self.identity.0 >> Identity::KIND_SHIFT) as u8)
    }

    pub(super) const fn number(self) -> header::Number {
        header::Number::from_masked(self.identity.0)
    }
}

/// Authenticated packet kind and its bounded packet number in one machine
/// word. QUIC reserves exactly the upper two bits of every packet number, so
/// this representation preserves both proofs without another field.
#[derive(Clone, Copy)]
#[repr(transparent)]
struct Identity(u64);

impl Identity {
    const KIND_SHIFT: u32 = 62;

    const fn new(kind: PacketKind, number: header::Number) -> Self {
        Self(((kind.0 as u64) << Self::KIND_SHIFT) | number.get())
    }
}

/// Authenticated packet type, preserved independently from packet-number space.
/// In particular, 0-RTT and 1-RTT share a number space but not frame legality.
#[derive(Clone, Copy, PartialEq, Eq)]
#[repr(transparent)]
pub(super) struct PacketKind(u8);

impl PacketKind {
    pub(super) const INITIAL: Self = Self(0);
    pub(super) const HANDSHAKE: Self = Self(1);
    pub(super) const ZERO_RTT: Self = Self(2);
    pub(super) const ONE_RTT: Self = Self(3);

    const fn epoch(self) -> conn::Epoch {
        match self.0 {
            0 => conn::Epoch::Initial,
            1 => conn::Epoch::Handshake,
            _ => conn::Epoch::Application,
        }
    }

    const fn is_app(self) -> bool {
        self.0 >= Self::ZERO_RTT.0
    }

    fn allows(self, kind: u8, local: Initiator) -> bool {
        match kind {
            frame::TYPE_PADDING | frame::TYPE_PING | frame::TYPE_CONNECTION_CLOSE => true,
            frame::TYPE_ACK | frame::TYPE_ACK_ECN | frame::TYPE_CRYPTO => self != Self::ZERO_RTT,
            frame::TYPE_NEW_TOKEN | frame::TYPE_HANDSHAKE_DONE => {
                self == Self::ONE_RTT && matches!(local, Initiator::Client)
            }
            frame::TYPE_NEW_CONNECTION_ID
            | frame::TYPE_RETIRE_CONNECTION_ID
            | frame::TYPE_PATH_CHALLENGE
            | frame::TYPE_PATH_RESPONSE => self == Self::ONE_RTT,
            _ => self.is_app(),
        }
    }
}

pub(super) enum Disposition {
    Commit,
    Drop,
}

/// Packet kind occupies padding already required by the packet number and timestamp.
const _: () =
    assert!(std::mem::size_of::<PacketMeta>() == std::mem::size_of::<(u64, time::Instant)>());
const _: () = {
    assert!(std::mem::size_of::<Identity>() == std::mem::size_of::<u64>());
    assert!(widths::MAX < 1_u64 << Identity::KIND_SHIFT);
    assert!(std::mem::size_of::<PacketKind>() == std::mem::size_of::<u8>());
    assert!(!std::mem::needs_drop::<PacketKind>());
    assert!(PacketKind::INITIAL.0 == 0);
    assert!(PacketKind::HANDSHAKE.0 == 1);
    assert!(PacketKind::ZERO_RTT.0 == 2);
    assert!(PacketKind::ONE_RTT.0 == 3);
};
