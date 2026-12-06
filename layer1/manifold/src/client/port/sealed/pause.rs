use std::ops::ControlFlow;

use dope_core::{
    driver::{route::Identity, schedule::app},
    io::transfer,
};
use dope_net::link::egress::data;
use o3::{base::cell::region, depot};

use crate::client::{app::request, close, port};
use crate::network::conn::egress::{credit, metadata::pool::store::index::Index};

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
    pub(in crate::client::port) bound: port::Bound<'entry, 'd, B, K, ID>,
    drain: &'view mut request::Requests<'token, 'turn, 'd, B, ID>,
}

pub struct Head<'head, 'turn, 'd, S> {
    source: &'head mut S,
    index: Index<'d>,
    permit: app::Permit<'turn, 'd>,
}

impl<'entry, 'view, 'token, 'turn, 'd, B: data::raw::Payload<'d>, ID: Identity, K: Copy>
    Pause<'entry, 'view, 'token, 'turn, 'd, B, ID, K>
{
    pub fn try_new(
        port: &'entry port::Port<'d, B, ID, K>,
        requests: &'view mut request::Requests<'token, 'turn, 'd, B, ID>,
    ) -> Option<Self> {
        let conn = requests.connection();
        let slot = port.slot(conn)?;
        Some(Self {
            bound: (slot, slot.state().suspend(conn)?),
            drain: requests,
        })
    }

    fn select(&mut self) -> Option<Head<'_, 'turn, 'd, Self>> {
        let index = self.bound.0.queue().state().links.head()?;
        let permit = self.drain.permit()?;
        Some(Head {
            source: self,
            index,
            permit,
        })
    }

    fn current(&self) -> ControlFlow<()> {
        let (slot, proof) = self.bound;
        if slot.state().is_suspended(proof) {
            ControlFlow::Continue(())
        } else {
            ControlFlow::Break(())
        }
    }

    pub fn head(&mut self) -> Option<(K, Head<'_, 'turn, 'd, Self>)> {
        let head = self.select()?;
        let node = head.source.bound.0.queue().pool.store.node(head.index);
        let cell = head.source.drain.region.borrow(&node.cell);
        // SAFETY: the linked port head was published with both its value and its tag.
        let tag = unsafe { cell.value.assume_init_ref().1.assume_init() };
        Some((tag, head))
    }
}

impl<'d, B: data::raw::Payload<'d>, ID: Identity> Pause<'_, '_, '_, '_, 'd, B, ID> {
    pub fn advance(&mut self) -> ControlFlow<()> {
        self.current()?;
        let Some(head) = self.select() else {
            return ControlFlow::Break(());
        };
        head.submit()
    }
}

impl<'turn, 'd, B: data::raw::Payload<'d>, ID: Identity, K: Copy>
    Head<'_, 'turn, 'd, Pause<'_, '_, '_, 'turn, 'd, B, ID, K>>
{
    pub fn region(&mut self) -> &mut region::Token<region::Identity<'d>> {
        self.source.drain.region
    }

    pub fn advance(self) -> ControlFlow<()> {
        self.source.current()?;
        self.submit()
    }

    fn submit(self) -> ControlFlow<()> {
        let queue = self.source.bound.0.queue();
        let drain = &mut *self.source.drain;
        let node = queue.pool.store.node(self.index);
        // SAFETY: this attached head retains its published geometry until it is unlinked.
        let geometry = unsafe { drain.region.borrow(&node.cell).geometry() };
        let dest = match drain.reserve(self.permit, geometry) {
            Ok(index) => index,
            Err(request::Capacity::Waiting) => return ControlFlow::Break(()),
            Err(request::Capacity::Rejected(cause)) => {
                drain.close(close::Directive::cut_retry(close::Reason::Egress(cause)));
                return ControlFlow::Break(());
            }
        };
        let cell = drain.region.borrow_mut(&node.cell);
        cell.remaining = transfer::Len::ZERO;
        // SAFETY: reserve touched only the native destination. This source head
        // and its stored successor still belong to the same suspended port.
        let body = unsafe {
            depot::raw::EndsPop::advance(&queue.state().links, cell.next);
            cell.value.assume_init_read().0
        };
        drain.queue.commit(drain.region, dest, body, (), geometry);
        node.release(
            queue,
            self.index,
            credit::Lane::new(queue).account(),
            drain.region,
        );
        ControlFlow::Continue(())
    }

    pub fn discard(self) -> ControlFlow<()> {
        self.source.current()?;
        let queue = self.source.bound.0.queue();
        let node = queue.pool.store.node(self.index);
        let account = credit::Lane::new(queue).account();
        // SAFETY: the suspended generation still owns the head selected before region() was lent.
        let (_, body) =
            unsafe { node.retire(queue, account, self.index, self.source.drain.region) };
        drop(body);
        ControlFlow::Continue(())
    }
}

impl<'d, B: data::raw::Payload<'d>, ID: Identity, K: Copy> Drop
    for Pause<'_, '_, '_, '_, 'd, B, ID, K>
{
    fn drop(&mut self) {
        let (slot, proof) = self.bound;
        let entry = slot.state();
        entry.restore(proof);
        if slot.queue().is_empty()
            && matches!(entry.take_signal(proof), port::raw::Signal::Shutdown)
        {
            self.drain.finish_write();
        }
    }
}
