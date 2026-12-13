use crate::context::wake;
use crate::core::driver::route::{indices::SlotIndex, table::conn};
use crate::manifold::app::receive::limits;
use crate::manifold::client::app::request::Requests;
use crate::manifold::network::conn::identity;
use crate::net::port::Activation;
use crate::net::port::entry;
use crate::net::port::state;
use crate::net::port::{self, entry::Entry};
use crate::net::read;
use dope::core::driver::route::Identity;
use dope::manifold::app::{Maintain, Park};
use o3::buffer::resident;
use o3::buffer::storage;
use o3::{alloc, base::cell::region, depot::queue::pool::fair};
use std::{cell::Cell, ops::ControlFlow};
pub(crate) mod channel;
mod row;
use row::Row;

pub(crate) struct Table<'d, R, E, I: identity::Identity> {
    rows: fair::Table<'d, R, Entry<'d, E, I>>,
    capacity: conn::Capacity,
    receive: read::Config,
    shutting_down: Cell<bool>,
}

impl<'d, R, E, I: identity::Identity> Table<'d, R, E, I> {
    pub(in crate::net) fn try_new(
        plan: port::Plan,
        region: &region::Token<region::Identity<'d>>,
    ) -> Result<Self, alloc::Error> {
        Ok(Self {
            rows: fair::Table::try_new(plan.queues, region)?,
            capacity: plan.connections(),
            receive: plan.receive,
            shutting_down: Cell::new(false),
        })
    }

    pub(crate) const fn capacity(&self) -> conn::Capacity {
        self.capacity
    }

    pub(in crate::net) fn retention(&self) -> limits::Retention {
        limits::Retention::new(0, self.receive.slots.get() as usize)
    }

    fn at(&self, slot: SlotIndex) -> Option<Row<'_, 'd, R, E, I>> {
        Some(Row {
            member: self.rows.get(slot.index().get() as usize)?,
            limit: &self.receive,
        })
    }

    fn bound(&self, token: I) -> Option<Row<'_, 'd, R, E, I>> {
        let row = self.at(token.slot())?;
        (row.token.get() == Some(token)).then_some(row)
    }

    pub(in crate::net) fn pop_deferred(&self) -> Option<(I, &Entry<'d, E, I>)> {
        let entry = self.rows.take_front::<false>()?;
        let Some(token) = entry.token.get() else {
            unreachable!("member")
        };
        Some((token, entry))
    }

    pub(crate) fn progress(&self) -> ControlFlow<()> {
        if self.rows.is_pending() {
            ControlFlow::Break(())
        } else {
            ControlFlow::Continue(())
        }
    }

    fn maintain_one(&self, region: &mut region::Token<region::Identity<'d>>) -> ControlFlow<()> {
        if let Some((member, empty)) = self.rows.drain_one::<true>(region) {
            if empty {
                member.state().drain_waiting.set(false);
                if !self.shutting_down.get() {
                    Row {
                        member,
                        limit: &self.receive,
                    }
                    .notify();
                }
            }
            return ControlFlow::Continue(());
        }
        let Some((member, cursor)) = self.rows.current() else {
            return ControlFlow::Break(());
        };
        let entry = member.state();
        let (removed, empty) = {
            let (chunk, empty) = member.pop(region);
            (chunk.is_some(), empty)
        };
        if removed {
            if !empty || entry.requests.presence() == entry::Presence::Present {
                return ControlFlow::Continue(());
            }
        } else {
            entry.requests.close();
        }
        cursor.advance();
        ControlFlow::Continue(())
    }

    pub(crate) fn shutdown(&self) {
        if !self.shutting_down.replace(true) {
            self.rows.start_scan();
        }
    }

    pub(crate) fn channel(&self) -> channel::Channel<'_, 'd, R, E, I> {
        channel::Channel { port: self }
    }

    pub(crate) fn activate(&self, token: I, wake: wake::RootWaker<'d>) -> Activation {
        self.activate_as(token, Some(wake))
    }

    pub(crate) fn defer(&self, token: I) -> Activation {
        self.activate_as(token, None)
    }

    fn activate_as(&self, token: I, wake: Option<wake::RootWaker<'d>>) -> Activation {
        let Some(entry) = self.at(token.slot()) else {
            return Activation::Rejected;
        };
        if self.shutting_down.get()
            || entry.member.is_linked::<true>()
            || entry.member.is_linked::<false>()
            || !entry.member.is_empty()
        {
            return Activation::Rejected;
        }
        match entry.requests.presence() {
            entry::Presence::Present => return Activation::Rejected,
            entry::Presence::Absent => {}
        }
        if state::Change::Retained == entry.state.activate() {
            return Activation::Rejected;
        }
        entry.root_wake.set(wake);
        entry.requests.close.set(false);
        entry.drain_waiting.set(false);
        entry.token.set(Some(token));
        Activation::Active
    }

    pub(crate) fn drain<ROUTE: Identity>(
        &self,
        token: I,
        requests: &mut Requests<'_, '_, 'd, storage::Shared<resident::State<'d>>, ROUTE>,
    ) {
        use crate::manifold::client::close::{Directive, LocalOrigin, Reason};

        let Some(entry) = self.bound(token) else {
            return;
        };
        if let Some(staged) = entry.requests.front(&entry.state.send)
            && let Err(reason) = staged.try_admit(requests)
        {
            requests.close(Directive::cut_retry(Reason::Egress(reason)));
        }
        if entry.requests.close.take() {
            requests.close(Directive::reconnect(Reason::Local(LocalOrigin::ApiRequest)));
        }
    }

    pub(in crate::net) fn requests(&self, token: I) -> Option<&entry::Entry<'d, E, I>> {
        Some(self.bound(token)?.member.state())
    }
}

impl<'d, R, E, I: identity::Identity> Maintain<'d> for &Table<'d, R, E, I> {
    fn park(self, Park { work, regions }: Park<'_, '_, 'd>) {
        while let Some(lease) = work.lease() {
            if self.maintain_one(&mut regions.0).is_break() {
                return;
            }
            let _permit = lease.commit();
        }
    }
}

const _: () = {
    use crate::{core::driver::route::KeyTag, manifold::client::conn::Id};
    use o3::depot::arena::linked::fifo::ends;
    use std::{mem, ptr};
    type I<'d> = Id<'d, KeyTag<0>>;
    assert!(
        mem::size_of::<Table<'_, u64, (), I<'_>>>()
            <= mem::size_of::<(
                ptr::NonNull<Entry<'_, (), I<'_>>>,
                conn::Capacity,
                Option<SlotIndex>,
                [usize; 6],
                Option<ends::Cell<Option<I<'_>>>>,
                ends::Cell<Option<I<'_>>>,
                bool,
            )>()
    );
    assert!(mem::align_of::<Table<'_, u64, (), I<'_>>>() == mem::align_of::<usize>());
};
