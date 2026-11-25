use std::num::NonZero;

use dope_core::io::transfer;
use o3::depot::capacity;

use crate::link::egress::{Credit, Entries, Resident, lane};

const BANK: Credit = Credit::fixed::<{ 1 << 11 }, { 1 << 19 }>();

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Config {
    kind: Kind,
    shared: Credit,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
enum Kind {
    Split,
    Shared,
}

impl Config {
    pub const DEFAULT: Self = Self {
        kind: Kind::Split,
        shared: BANK,
    };

    /// Keeps the default reserves so any of these lanes can admit one frame in an empty arena.
    pub fn for_frame(lanes: lane::LaneCount, frame: transfer::NonZero) -> Self {
        let frame = frame.into_nonzero().get();
        let bank = BANK.resident().raw();
        if frame <= bank {
            return Self::DEFAULT;
        }
        let shared = bank.max(frame - BANK.resident().floor(lanes).raw());
        Self {
            shared: Credit::new(BANK.entries(), Resident::new(shared)),
            ..Self::DEFAULT
        }
    }

    pub const fn shared(shared: Credit) -> Self {
        Self {
            kind: Kind::Shared,
            shared,
        }
    }

    pub const fn shared_limit(self) -> [u32; 2] {
        [self.shared.entries().raw(), self.shared.resident().raw()]
    }

    const fn available(self, reserve: Credit) -> Credit {
        // A split frame fits the signed transfer bound; shared-only credit has zero reserve.
        Credit::new(
            Entries::new(self.shared.entries().raw() + reserve.entries().raw()),
            Resident::new(self.shared.resident().raw() + reserve.resident().raw()),
        )
    }

    pub const fn reserved(self) -> Credit {
        match self.kind {
            Kind::Split => BANK,
            Kind::Shared => Credit::fixed::<0, 0>(),
        }
    }

    /// Maximum retained metadata entries owned by one arena.
    pub const fn entries(self) -> Entries {
        self.available(self.reserved()).entries()
    }

    /// Maximum resident payload bytes owned by one arena.
    pub const fn bytes(self) -> Resident {
        self.available(self.reserved()).resident()
    }

    /// Maximum non-empty fixed-size chunks admitted by both credit axes.
    pub const fn chunks(self, bytes: transfer::NonZero) -> Option<NonZero<u32>> {
        let bytes = bytes.into_nonzero().get();
        let entries = self.entries().raw();
        let resident = self.bytes().raw() / bytes;
        let chunks = if entries < resident {
            entries
        } else {
            resident
        };
        capacity::Count::new(chunks).nonzero()
    }

    pub fn flights(self, lanes: lane::LaneCount) -> capacity::Count {
        capacity::Count::new(lanes.position().get().min(self.entries().raw()))
    }

    pub fn fits_all(self, lanes: lane::LaneCount, req: Credit) -> bool {
        let avail = self.available(self.reserved().floor(lanes));
        req.entries() <= avail.entries() && req.resident() <= avail.resident()
    }
}

impl Default for Config {
    fn default() -> Self {
        Self::DEFAULT
    }
}

const _: () = assert!(size_of::<Config>() == 3 * size_of::<u32>());
