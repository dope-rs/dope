use dope_sys::io::reactor::event;
use std::pin;

use crate::{
    driver::{
        life,
        schedule::{Turn, state::lanes},
    },
    executor,
};

pub struct Sweep<'driver, 'turn, 'd, Report> {
    pub(crate) turn: Turn<'turn, 'd>,
    pub(crate) driver: &'driver mut life::Lifecycle<'d, Report>,
    pub(crate) parks: usize,
    pub(crate) ahead: [usize; 2],
    pub(crate) groups: u32,
    pub(crate) coord: u32,
}

impl<'driver, 'turn, 'd: 'driver + 'turn, Report: event::Report<Event = crate::Reported>>
    Sweep<'driver, 'turn, 'd, Report>
{
    pub(crate) unsafe fn leaf<A: executor::raw::App<'d>>(&mut self, app: pin::Pin<&mut A>) {
        let peers = self.parks;
        let ahead = self.ahead;
        self.parks = peers.saturating_sub(1);
        self.ahead = [ahead[0].saturating_sub(1), ahead[1].saturating_sub(1)];
        let turn = self.turn;
        let ledgers = &turn.state.lanes;
        let _app = lanes::split(&ledgers.app, peers, ahead[0]);
        let _maint = lanes::split(&ledgers.maint, peers, ahead[1]);
        let _coord = if A::COORDS != 0 {
            let peers = self.groups as usize;
            let ahead = self.coord as usize;
            self.groups = self.groups.saturating_sub(1);
            self.coord = self.coord.saturating_sub(1);
            Some(lanes::split(&ledgers.coord, peers, ahead))
        } else {
            None
        };
        // SAFETY: this is the next admitted pinned leaf in the root census.
        unsafe { A::park(app, turn, &mut *self.driver) };
    }

    /// # Safety
    /// Consume the next admitted coordinator in the root's census order.
    pub unsafe fn coordinate<A: executor::raw::App<'d>>(&mut self, app: pin::Pin<&mut A>) {
        let peers = self.groups as usize;
        let ahead = self.coord as usize;
        self.groups = self.groups.saturating_sub(1);
        self.coord = self.coord.saturating_sub(1);
        let turn = self.turn;
        let _quota = lanes::split(&turn.state.lanes.coord, peers, ahead);
        // SAFETY: this is the admitted root's own coordinator and same turn.
        unsafe { A::park(app, turn, &mut *self.driver) };
    }
}
