use crate::desk::{self, lanes};
use dope::wake;
use dope_sys::socket::addr;
use o3::data::line;
use std::num;

/// the right to set the peers of one line
pub struct Group<'d, U: desk::Pool> {
    pub(super) at: line::Key<lanes::Crowd<'d, U>>,
    pub(super) stand: line::Key<lanes::Stand<'d, U>>,
}

impl<U: desk::Pool> Copy for Group<'_, U> {}

impl<U: desk::Pool> Clone for Group<'_, U> {
    fn clone(&self) -> Self {
        *self
    }
}

impl<'d, U: desk::Pool> Group<'d, U> {
    pub fn aim(
        self,
        desk: &mut desk::Desk<'d, U>,
        peers: &[addr::Internet],
        hint: Option<wake::Wake<'d>>,
    ) -> crate::desk::Change {
        desk.lanes.aim(self, peers, hint)
    }

    /// dials nobody and fails every question with `fault`
    pub fn void(self, desk: &mut desk::Desk<'d, U>, fault: U::Fault) -> crate::desk::Change {
        let change = desk.lanes.aim(self, &[], None);
        desk.lanes.crews.stands[self.stand].void = Some(fault);
        desk.drain(self.stand, fault);
        change
    }

    /// always this many lanes, 0: as many as needed
    pub fn hold(self, desk: &mut desk::Desk<'d, U>, count: u32) {
        use crate::desk::lanes::Quota;
        let all = &mut desk.lanes;
        let free = all.crews.share(self.at, count);
        all.crowds.rows[self.at].quota = if count == 0 {
            Quota::Any
        } else {
            Quota::Always(free)
        };
        all.short(self.at);
    }

    /// never more lanes than `count`
    pub fn most(self, desk: &mut desk::Desk<'d, U>, count: num::NonZeroU32) {
        let all = &mut desk.lanes;
        let free = all.crews.share(self.at, count.get());
        let quota = &mut all.crowds.rows[self.at].quota;
        *quota = quota.with(free);
        all.short(self.at);
    }
}
