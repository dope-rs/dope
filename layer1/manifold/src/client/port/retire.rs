use std::{mem::MaybeUninit, ops::ControlFlow};

use dope_core::driver::{route::Identity, schedule::app};
use o3::{
    base::cell::region,
    depot,
    mem::{quota, slot},
};

use crate::client::conn;
use crate::client::port::{Port, state};
use crate::network::connection::egress;
use crate::network::connection::egress::metadata::arena;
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

pub struct Drain<'entry, 'token, 'turn, 'd, B, ID: Identity, K: Copy = ()> {
    slot: Slot<'entry, 'd, B, ID, K>,
    live: state::Publication<'d, conn::Id<'d, ID>>,
    token: &'token mut region::Token<region::Identity<'d>>,
    work: app::Work<'turn, 'd>,
}

impl<B, ID: Identity, K: Copy> Drain<'_, '_, '_, '_, B, ID, K> {
    pub fn take(&mut self) -> quota::Admission<slot::Occupied<'_, B>> {
        let Some(work) = self.work.lease() else {
            return quota::Admission::Exhausted;
        };
        let queue = self.slot.queue();
        let links = &queue.state().links;
        let Some(index) = links.head() else {
            drop(work);
            return quota::Admission::Empty;
        };
        let _permit = work.commit();
        let node = queue.pool.store.node(index);
        {
            let cell = self.token.borrow_mut(&node.cell);
            cell.occupied = false;
            unsafe { depot::raw::EndsPop::advance(links, cell.next) };
        }
        node.release_detached(queue, index, credit::Lane::new(queue).account(), self.token);
        let cell = self.token.borrow_mut(&node.cell);
        let value = unsafe { &mut cell.value.assume_init_mut().0 };
        let backing = unsafe { &mut *std::ptr::from_mut(value).cast::<MaybeUninit<B>>() };
        quota::Admission::Item(unsafe { slot::Vacant::new(backing).assume_init() })
    }

    pub fn finish(self) -> egress::Cleared {
        if self.slot.queue().is_empty() {
            self.slot
                .state()
                .state
                .set(state::State::Retired(self.live));
            egress::Cleared::Done
        } else {
            egress::Cleared::Retry
        }
    }
}

impl<'d, B: data::raw::Payload<'d>, ID: Identity, K: Copy> Port<'d, B, ID, K> {
    pub fn retire<'entry, 'token, 'turn>(
        &'entry self,
        conn: conn::Id<'d, ID>,
        work: app::Work<'turn, 'd>,
        token: &'token mut region::Token<region::Identity<'d>>,
    ) -> ControlFlow<egress::Cleared, Drain<'entry, 'token, 'turn, 'd, B, ID, K>> {
        let Some(slot) = self
            .arena
            .get(dope_net::link::egress::lane::Lane::from_slot(conn.slot()))
        else {
            return ControlFlow::Break(egress::Cleared::Done);
        };
        let entry = slot.state();
        let live = match entry.state.get() {
            state::State::Publishing(owner) if owner == conn => {
                if entry.write.get().is_open() {
                    entry.write.set(state::WriteState::Sealed);
                }
                return ControlFlow::Break(egress::Cleared::Retry);
            }
            state::State::Active(live) | state::State::Suspended(live)
                if live.connection == conn =>
            {
                if !matches!(entry.write.get(), state::WriteState::Close(_)) {
                    entry.write.set(state::WriteState::Sealed);
                }
                let _ = entry.advance();
                entry.state.set(state::State::Draining(live));
                live
            }
            state::State::Draining(live) if live.connection == conn => live,
            _ => return ControlFlow::Break(egress::Cleared::Done),
        };
        ControlFlow::Continue(Drain {
            slot,
            live,
            token,
            work,
        })
    }
}
