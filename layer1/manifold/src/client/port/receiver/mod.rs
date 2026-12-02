use std::mem::MaybeUninit;

use dope_core::driver::{route::Identity, schedule::app};
use o3::{alloc, base::cell::region, depot, mem::Rejected};

use crate::client::app::request;
use crate::client::port::{Port, Sender, error, state, write};
use crate::client::{close, conn};
use crate::network::connection::egress::metadata::arena;
use crate::network::connection::egress::metadata::pool::store::index::Index;
use crate::network::connection::egress::reserve::demand;
use crate::network::connection::egress::{credit, metadata};
use crate::network::connection::identity::Identity as _;
use dope_net::link::egress::data;

type Slot<'entry, 'd, B, ID, K> = arena::Slot<
    'entry,
    'd,
    B,
    K,
    state::Entry<'d, conn::Id<'d, ID>>,
    metadata::Local,
    demand::Fallible,
    (),
>;

pub struct Pause<
    'entry,
    'view,
    'token,
    'turn,
    'd,
    B: data::raw::Payload<'d>,
    ID: Identity,
    K: Copy = (),
> {
    slot: Slot<'entry, 'd, B, ID, K>,
    transaction: state::Transaction<conn::Id<'d, ID>>,
    drain: &'view mut request::Requests<'token, 'turn, 'd, B, ID>,
}

pub struct Head<
    'head,
    'entry,
    'view,
    'token,
    'turn,
    'd,
    B: data::raw::Payload<'d>,
    ID: Identity,
    K: Copy,
> {
    source: &'head mut Pause<'entry, 'view, 'token, 'turn, 'd, B, ID, K>,
    index: Index<'d>,
    permit: app::Permit<'turn, 'd>,
}

impl<'entry, 'view, 'token, 'turn, 'd, B: data::raw::Payload<'d>, ID: Identity, K: Copy>
    Pause<'entry, 'view, 'token, 'turn, 'd, B, ID, K>
{
    pub fn head(&mut self) -> Option<(K, Head<'_, 'entry, 'view, 'token, 'turn, 'd, B, ID, K>)> {
        let index = self.slot.queue().state().links.head()?;
        let permit = self.drain.permit()?;
        let node = self.slot.queue().pool.store.node(index);
        let cell = self.drain.region.borrow(&node.cell);
        let tag = unsafe { cell.value.assume_init_ref().1.assume_init() };
        Some((
            tag,
            Head {
                source: self,
                index,
                permit,
            },
        ))
    }

    fn advance_head(&mut self, head: Index<'d>, permit: app::Permit<'turn, 'd>) -> bool {
        let source = self.slot.queue();
        let node = source.pool.store.node(head);
        let geometry = {
            let cell = self.drain.region.borrow(&node.cell);
            let stored = unsafe { cell.entry.assume_init_ref() };
            dope_net::link::egress::Geometry::new(stored.total, stored.resident)
        };
        let index = match self.drain.reserve(permit, geometry) {
            Ok(index) => index,
            Err(request::Capacity::Waiting) => return false,
            Err(request::Capacity::Rejected(cause)) => {
                self.drain
                    .close(close::Directive::cut_retry(close::Reason::Egress(cause)));
                return false;
            }
        };
        let value = {
            let cell = self.drain.region.borrow_mut(&node.cell);
            cell.occupied = false;
            unsafe { depot::raw::EndsPop::advance(&source.state().links, cell.next) };
            unsafe { cell.value.assume_init_read().0 }
        };
        self.drain.queue.commit(
            self.drain.region,
            index,
            value,
            geometry,
            dope_net::link::egress::Resident::ZERO,
        );
        node.release_detached(
            source,
            head,
            credit::Lane::new(source).account(),
            self.drain.region,
        );
        true
    }
}

impl<'turn, 'd, B: data::raw::Payload<'d>, ID: Identity> Pause<'_, '_, '_, 'turn, 'd, B, ID> {
    pub fn advance(&mut self) -> bool {
        if !self.slot.state().is_suspended(self.transaction) {
            return false;
        }
        let Some(head) = self.slot.queue().state().links.head() else {
            return false;
        };
        let Some(permit) = self.drain.permit() else {
            return false;
        };
        self.advance_head(head, permit)
    }
}

impl<'d, B: data::raw::Payload<'d>, ID: Identity, K: Copy> Head<'_, '_, '_, '_, '_, 'd, B, ID, K> {
    pub fn region(&mut self) -> &mut region::Token<region::Identity<'d>> {
        self.source.drain.region
    }

    pub fn advance(self) -> bool {
        let Self {
            source,
            index,
            permit,
        } = self;
        if !source.slot.state().is_suspended(source.transaction) {
            return false;
        }
        source.advance_head(index, permit)
    }

    pub fn discard(self) -> bool {
        let Self {
            source,
            index,
            permit: _permit,
        } = self;
        if !source.slot.state().is_suspended(source.transaction) {
            return false;
        }
        let queue = source.slot.queue();
        let node = queue.pool.store.node(index);
        {
            let cell = source.drain.region.borrow_mut(&node.cell);
            cell.occupied = false;
            unsafe { depot::raw::EndsPop::advance(&queue.state().links, cell.next) };
        }
        node.release_detached(
            queue,
            index,
            credit::Lane::new(queue).account(),
            source.drain.region,
        );
        unsafe {
            source
                .drain
                .region
                .borrow_mut(&node.cell)
                .value
                .assume_init_drop()
        };
        true
    }
}

impl<'d, B: data::raw::Payload<'d>, ID: Identity, K: Copy> Drop
    for Pause<'_, '_, '_, '_, 'd, B, ID, K>
{
    fn drop(&mut self) {
        let entry = self.slot.state();
        entry.restore(self.transaction);
        if self.slot.queue().is_empty()
            && matches!(entry.take_signal(self.transaction), state::Signal::Shutdown)
        {
            self.drain.finish_write();
        }
    }
}

impl<'d, B: data::raw::Payload<'d>, ID: Identity, K: Copy> Port<'d, B, ID, K> {
    pub fn pause<'entry, 'view, 'token, 'turn>(
        &'entry self,
        requests: &'view mut request::Requests<'token, 'turn, 'd, B, ID>,
    ) -> Option<Pause<'entry, 'view, 'token, 'turn, 'd, B, ID, K>> {
        let (slot, transaction) = self.entry(requests.connection())?;
        match slot.state().suspend(transaction) {
            state::Suspension::Suspended => Some(Pause {
                slot,
                transaction,
                drain: requests,
            }),
            state::Suspension::Stale => None,
        }
    }
}

impl<'d, B: data::raw::Payload<'d>, ID: Identity> Port<'d, B, ID> {
    pub fn drain_ready<'entry, 'turn>(
        &'entry self,
        requests: &mut request::Requests<'_, 'turn, 'd, B, ID>,
    ) -> Option<Sender<'entry, 'd, B, ID>> {
        let mut pause = self.pause(requests)?;
        let (slot, transaction) = (pause.slot, pause.transaction);
        let mut moved = false;
        while pause.advance() {
            moved = true;
        }
        drop(pause);
        if moved {
            Some(Sender::new(slot, transaction))
        } else {
            None
        }
    }
}

impl<'d, B: data::raw::Payload<'d>, ID: Identity, K: Copy> Port<'d, B, ID, K> {
    pub fn try_new(
        store: arena::Store<'d>,
        token: &region::Token<region::Identity<'d>>,
    ) -> Result<Self, alloc::Error> {
        Ok(Self {
            arena: arena::Arena::try_new(token, store)?,
        })
    }

    pub fn capacity(&self) -> dope_net::link::egress::lane::LaneCount {
        self.arena.len()
    }

    /// Exact retained-credit policy encoded by the live arena.
    pub fn config(&self) -> dope_net::link::egress::Config {
        self.arena.config()
    }

    /// Applies port admission to the engine-owned activation.
    pub fn try_activate<R>(
        &self,
        active: &conn::Activation<'_, 'd, ID, R>,
    ) -> Result<(), error::Open> {
        let conn = active.connection();
        let Some(slot) = self
            .arena
            .get(dope_net::link::egress::lane::Lane::from_slot(conn.slot()))
        else {
            return Err(error::Open::Unknown);
        };
        slot.state().try_activate(conn, active.ready())
    }

    pub fn try_enqueue(
        &self,
        token: &mut region::Token<region::Identity<'d>>,
        conn: conn::Id<'d, ID>,
        body: B,
        tag: K,
    ) -> Result<(), Rejected<B, write::Error>> {
        let charge = dope_net::link::egress::Charge::of(&body);
        let Some(slot) = self
            .arena
            .get(dope_net::link::egress::lane::Lane::from_slot(conn.slot()))
        else {
            return Err(Rejected::new(body, write::Error::Unknown));
        };
        let entry = slot.state();
        let Some(proof) = entry.writable(conn) else {
            return Err(Rejected::new(body, write::Error::Inactive));
        };
        let geometry = match charge.try_geometry() {
            Ok(geometry) => geometry,
            Err(cause) => return Err(Rejected::new(body, write::Error::Rejected(cause.into()))),
        };
        let queue = slot.queue();
        let amount =
            credit::Amount::new(dope_net::link::egress::Entries::new(1), geometry.resident());
        if !queue.fits(amount) {
            return Err(Rejected::new(
                body,
                write::Error::Rejected(dope_net::link::egress::Rejection::LaneCapacity { charge }),
            ));
        }
        let index = match queue.try_one(token, geometry) {
            Ok(index) => index,
            Err(cause) => {
                return Err(Rejected::new(
                    body,
                    write::Error::Rejected(dope_net::link::egress::Rejection::Capacity {
                        charge,
                        cause,
                    }),
                ));
            }
        };
        let cell = token.borrow_mut(&queue.pool.store.node(index).cell);
        cell.value.write((body, MaybeUninit::new(tag)));
        unsafe {
            queue.publish_initialized(
                token,
                index,
                geometry,
                dope_net::link::egress::Resident::ZERO,
            )
        };
        entry.mark_ready(proof);
        Ok(())
    }

    /// Retires this generation; full close supersedes write-half shutdown.
    pub fn close(&self, conn: conn::Id<'d, ID>, rule: close::Directive) {
        let Some(slot) = self
            .arena
            .get(dope_net::link::egress::lane::Lane::from_slot(conn.slot()))
        else {
            return;
        };
        slot.state().close(conn, rule);
    }

    /// Consumes this generation's pending close independently of payload draining.
    pub fn take_close(&self, conn: conn::Id<'d, ID>) -> Option<close::Directive> {
        self.arena
            .get(dope_net::link::egress::lane::Lane::from_slot(conn.slot()))?
            .state()
            .take_close(conn)
    }

    /// Orders write-half shutdown after all payloads already admitted for this
    /// exact connection generation.
    pub fn finish_write(&self, conn: conn::Id<'d, ID>) -> Result<(), error::Shutdown> {
        let Some(slot) = self
            .arena
            .get(dope_net::link::egress::lane::Lane::from_slot(conn.slot()))
        else {
            return Err(error::Shutdown::Unknown);
        };
        slot.state().shutdown(conn)
    }
}
