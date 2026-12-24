use crate::{
    desk::{self, lanes},
    io,
};
use dope::{random, timer};
use o3::data::line;

/// the peers of every group
pub(crate) struct Crowds<'d, U: desk::Pool> {
    pub(crate) rows: line::Rows<lanes::Crowd<'d, U>, 1>,
    /// jitter for the pauses
    pub(crate) salt: random::Salt,
}

/// one more lane to dial
pub(crate) struct Need<'d, U: desk::Pool> {
    pub(crate) group: line::Key<lanes::Crowd<'d, U>>,
    pub(crate) target: u32,
    /// the number of the new lane, and those still free
    pub(crate) number: Option<(lanes::Number, lanes::Numbers)>,
}

impl<'d, U: desk::Pool> Crowds<'d, U> {
    pub(crate) const fn new(salt: random::Salt) -> Self {
        Self {
            rows: line::Rows::BLANK,
            salt,
        }
    }

    pub(crate) fn add(
        &mut self,
        line: line::Key<lanes::Stand<'d, U>>,
    ) -> line::Key<lanes::Crowd<'d, U>> {
        let Ok(room) = self.rows.room() else {
            use dope_sys::kernel::raw::Native;
            Native::invalid(format_args!("no number for one more group"))
        };
        room.push(lanes::Crowd::new(line))
    }

    /// the first crowd that lacks a lane and has a peer to dial
    pub(crate) fn want(
        &self,
        wants: &lanes::Wants<'d, U>,
        now: timer::Tick,
    ) -> Option<Need<'d, U>> {
        let mut short = wants.as_ref().short.iter(&self.rows);
        short.find_map(|(group, crowd)| {
            use o3::data::set::Bitset;
            let target = crowd.eligible(now)?;
            let number = match crowd.quota.free() {
                Some(free) => Some(Bitset::split_first(free)?),
                None => None,
            };
            Some(Need {
                group,
                target,
                number,
            })
        })
    }

    /// when the next work is due
    pub(crate) fn rest(&self, wants: &lanes::Wants<'d, U>, now: timer::Tick) -> timer::Due {
        let lists = wants.as_ref();
        if !(lists.ready.is_empty()
            && lists.over.is_empty()
            && lists.cut.is_empty()
            && lists.returned.is_empty())
        {
            return timer::Due::PAST;
        }
        lists
            .short
            .iter(&self.rows)
            .map(|(_at, crowd)| crowd.rest(now))
            .fold(timer::Due::NONE, timer::Due::min)
    }

    pub(crate) fn origin<'o>(&self, lane: &lanes::Peer<'d, U>) -> io::Origin<'o> {
        io::Origin {
            door: 0,
            peer: Some(self.rows[lane.group.at].address(lane.target)),
            alpn: None,
            leaf: None,
        }
    }
}
