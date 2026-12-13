use std::ops::ControlFlow;

use dope_core::{
    driver::{route::Identity, schedule::app},
    io::transfer,
};
use dope_net::link::egress::{Geometry, Resident, data};
use o3::{
    base::cell::region,
    depot::{arena::linked::row, queue::pool::fair::credit::Accounts},
};

use crate::client::{
    app::request,
    close, conn,
    port::{self, entry},
};
use crate::network::conn::egress::reserve::demand;

pub struct Pause<'entry, 'view, 'token, 'turn, 'd, B: data::Payload<'d>, ID: Identity, K: Copy = ()>
{
    pub(in crate::client::port) bound: port::Bound<'entry, 'd, B, K, ID>,
    drain: &'view mut request::Requests<'token, 'turn, 'd, B, ID>,
}

pub struct Head<'head, 'turn, 'd, B: data::Payload<'d>, ID: Identity, K: Copy> {
    row: row::Published<
        'head,
        'head,
        'd,
        B,
        K,
        transfer::NonZero,
        Accounts<row::Ends>,
        demand::Fallible,
    >,
    proof: entry::Transaction<'head, 'd, conn::Id<'d, ID>>,
    lane: &'head mut request::Lane<'turn, 'd, B>,
    close: &'head mut Option<close::Directive>,
    permit: app::Permit<'turn, 'd>,
}

impl<'entry, 'view, 'token, 'turn, 'd, B: data::Payload<'d>, ID: Identity, K: Copy>
    Pause<'entry, 'view, 'token, 'turn, 'd, B, ID, K>
{
    pub fn try_new(
        port: &'entry port::Port<'d, B, ID, K>,
        requests: &'view mut request::Requests<'token, 'turn, 'd, B, ID>,
    ) -> Option<Self> {
        let conn = requests.connection();
        let slot = port.slot(conn)?;
        Some(Self {
            bound: (slot.queue(), slot.state().suspend(conn)?),
            drain: requests,
        })
    }

    fn select(&mut self) -> Option<Head<'_, 'turn, 'd, B, ID, K>> {
        let row = self.bound.0.front(self.drain.region)?;
        let permit = self.drain.lane.permit()?;
        Some(Head {
            row,
            proof: self.bound.1,
            lane: &mut self.drain.lane,
            close: &mut self.drain.close,
            permit,
        })
    }

    pub fn head(&mut self) -> Option<(K, Head<'_, 'turn, 'd, B, ID, K>)> {
        self.bound.1.paused().continue_value()?;
        let head = self.select()?;
        Some((head.row.tag(), head))
    }
}

impl<'d, B: data::Payload<'d>, ID: Identity> Pause<'_, '_, '_, '_, 'd, B, ID> {
    pub fn advance(&mut self) -> ControlFlow<()> {
        self.bound.1.paused()?;
        self.transfer()
    }

    pub(in crate::client::port) fn transfer(&mut self) -> ControlFlow<()> {
        let Some(head) = self.select() else {
            return ControlFlow::Break(());
        };
        head.submit()
    }
}

impl<'turn, 'd, B: data::Payload<'d>, ID: Identity, K: Copy> Head<'_, 'turn, 'd, B, ID, K> {
    pub fn region(&mut self) -> &mut region::Cells<region::Identity<'d>> {
        self.row.cells()
    }

    pub fn advance(self) -> ControlFlow<()> {
        self.proof.paused()?;
        self.submit()
    }

    fn submit(self) -> ControlFlow<()> {
        let mut row = self.row;
        let (wire, resident) = row.geometry();
        let geometry = Geometry::new(wire, Resident::new(resident));
        let dest = match self.lane.reserve(self.permit, row.cells(), geometry) {
            Ok(dest) => dest,
            Err(request::Capacity::Waiting) => return ControlFlow::Break(()),
            Err(request::Capacity::Rejected(cause)) => {
                request::merge(
                    self.close,
                    close::Directive::cut_retry(close::Reason::Egress(cause)),
                );
                return ControlFlow::Break(());
            }
        };
        row.transfer(dest.0);
        ControlFlow::Continue(())
    }

    pub fn discard(self) -> ControlFlow<()> {
        self.proof.paused()?;
        drop(self.row.pop());
        ControlFlow::Continue(())
    }
}

impl<'d, B: data::Payload<'d>, ID: Identity, K: Copy> Drop for Pause<'_, '_, '_, '_, 'd, B, ID, K> {
    fn drop(&mut self) {
        let (queue, proof) = self.bound;
        if matches!(proof.restore(queue.is_empty()), entry::Signal::Shutdown) {
            self.drain.finish_write();
        }
    }
}
