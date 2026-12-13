use dope_sys::io::reactor::event;
use std::pin;

use crate::{
    driver::{
        life,
        schedule::{Turn, state::lanes},
    },
    executor::{self, session},
};

pub struct Sweep<'driver, 'turn, 'i, 'd, Report> {
    pub(crate) turn: Turn<'turn, 'd>,
    pub(crate) driver: &'driver mut life::Lifecycle<'d, Report>,
    pub(crate) permit: session::Permit<'i, 'd>,
    pub(crate) parks: usize,
    pub(crate) ahead: [usize; 2],
    pub(crate) groups: u32,
    pub(crate) coord: u32,
}

impl<'driver, 'turn, 'i, 'd: 'driver + 'turn, Report: event::Report<Event = crate::Reported>>
    Sweep<'driver, 'turn, 'i, 'd, Report>
{
    /// # Safety
    /// Pass the next pinned owner in census order with LEAF matching its admitted role.
    pub unsafe fn park<const LEAF: bool, A: executor::raw::App<'d> + 'i>(
        &mut self,
        app: pin::Pin<&mut A>,
    ) {
        let turn = self.turn;
        let ledgers = &turn.state.lanes;
        let _app;
        let _maint;
        let _coord;
        if LEAF {
            let peers = self.parks;
            let ahead = self.ahead;
            self.parks = peers.saturating_sub(1);
            self.ahead = [ahead[0].saturating_sub(1), ahead[1].saturating_sub(1)];
            _app = lanes::split(&ledgers.app, peers, ahead[0]);
            _maint = lanes::split(&ledgers.maint, peers, ahead[1]);
        }
        if !LEAF || A::COORDS != 0 {
            let peers = self.groups as usize;
            let ahead = self.coord as usize;
            self.groups = self.groups.saturating_sub(1);
            self.coord = self.coord.saturating_sub(1);
            _coord = lanes::split(&ledgers.coord, peers, ahead);
        }
        unsafe { A::park(app, turn, &mut *self.driver, self.permit) };
    }
}
