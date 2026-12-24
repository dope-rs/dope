use dope::{timer, wake};
use dope_manifold::{conn, io};

/// what one turn is told, for a test that has no wire
pub struct Turn {
    bell: wake::Bell,
    purse: Option<conn::Purse>,
}

impl Default for Turn {
    fn default() -> Self {
        Self::new()
    }
}

impl Turn {
    /// its worker lends whatever is asked
    pub fn new() -> Self {
        Self {
            bell: wake::Bell::new().expect("bell"),
            purse: None,
        }
    }

    /// its worker has nothing left to lend
    pub fn poor() -> Self {
        Self::lends(0)
    }

    /// its worker has `pool` bytes to lend, at most half of them for what it makes itself
    pub fn lends(pool: u64) -> Self {
        use crate::HOUSE;
        use dope::{limit::Purse, random::Seed};
        use std::num::NonZeroU32;
        let cut = Purse {
            house: HOUSE,
            line: NonZeroU32::MIN,
            tails: 1,
            windows: 1,
            pool,
            workers: NonZeroU32::MIN,
        };
        Self {
            purse: Some(conn::Purse::new(cut, &Seed::from_bytes([7; 16]))),
            ..Self::new()
        }
    }

    pub fn pass(&self, now: timer::Tick) -> io::Pass<'_> {
        use dope::wake::At;
        use dope_manifold::conn::Ranks;
        io::Pass {
            now,
            bell: &self.bell,
            bells: At::FIRST.rows(0),
            purse: self
                .purse
                .as_ref()
                .map_or(Ranks::NONE, |purse| purse.ranks(1)),
        }
    }
}
