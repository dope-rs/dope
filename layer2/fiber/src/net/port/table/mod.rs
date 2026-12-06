use crate::context::wake;
use crate::core::driver::route::{indices::SlotIndex, table::conn};
use crate::manifold::app::receive::limits;
use crate::manifold::client::app::request::Requests;
use crate::manifold::network::conn::identity;
use crate::net::port::active;
use crate::net::port::entry;
use crate::net::port::state;
use crate::net::port::{self, entry::Entry};
use dope::core::driver::route::Identity;
use dope::manifold::app::{Maintain, Park};
use o3::buffer::resident;
use o3::buffer::storage;
use o3::{alloc, base::cell::region};
use std::{cell::Cell, ops::ControlFlow};
pub(crate) mod channel;
mod sealed;

pub(crate) struct Table<'d, R, E, I: identity::Identity> {
    store: sealed::Storage<'d, R, E, I>,
    shutting_down: Cell<bool>,
}

impl<'d, R, E, I: identity::Identity> Table<'d, R, E, I> {
    pub(in crate::net) fn try_new(
        plan: port::Plan,
        defer: bool,
        region: &region::Token<region::Identity<'d>>,
    ) -> Result<Self, alloc::Error> {
        Ok(Self {
            store: sealed::Storage::try_new(plan, defer, region)?,
            shutting_down: Cell::new(false),
        })
    }

    pub(crate) const fn capacity(&self) -> conn::Capacity {
        self.store.capacity()
    }

    pub(in crate::net) fn retention(&self) -> limits::Retention {
        self.store.retention()
    }

    pub(in crate::net) fn pop_deferred(&self) -> Option<(I, &Entry<'d, E, I>)> {
        self.store.pop_deferred()
    }

    pub(crate) fn shutdown(&self) {
        if !self.shutting_down.replace(true) {
            self.store.shutdown.set(Some(SlotIndex::ZERO));
        }
    }

    pub(crate) fn progress(&self) -> ControlFlow<()> {
        self.store.progress()
    }

    pub(crate) fn channel(&self) -> channel::Channel<'_, 'd, R, E, I> {
        channel::Channel { port: self }
    }

    pub(crate) fn activate(&self, token: I, wake: wake::RootWaker<'d>) -> active::Activation {
        self.activate_as(token, Some(wake))
    }

    pub(crate) fn defer(&self, token: I) -> active::Activation {
        self.activate_as(token, None)
    }

    fn activate_as(&self, token: I, wake: Option<wake::RootWaker<'d>>) -> active::Activation {
        let Some(entry) = self.store.at(token.slot()) else {
            return active::Activation::Rejected;
        };
        if self.shutting_down.get() || !entry.links.is_empty() || !entry.state.is_empty() {
            return active::Activation::Rejected;
        }
        match entry.requests.presence() {
            entry::Presence::Present => return active::Activation::Rejected,
            entry::Presence::Absent => {}
        }
        if state::Change::Retained == entry.state.activate() {
            return active::Activation::Rejected;
        }
        entry.root_wake.set(wake);
        entry.requests.close.set(false);
        entry.drain_waiting.set(false);
        entry.token.set(Some(token));
        active::Activation::Active
    }

    pub(crate) fn drain<ROUTE: Identity>(
        &self,
        token: I,
        requests: &mut Requests<'_, '_, 'd, storage::Shared<resident::State<'d>>, ROUTE>,
    ) {
        use crate::manifold::client::close::{Directive, LocalOrigin, Reason};

        let Some(entry) = self.store.bound(token) else {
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
        Some(self.store.bound(token)?.entry)
    }
}

impl<'d, R, E, I: identity::Identity> Maintain<'d> for &Table<'d, R, E, I> {
    fn park(self, Park { work, regions }: Park<'_, '_, 'd>) {
        while let Some(lease) = work.lease() {
            if self
                .store
                .maintain_one(&mut regions.0, &self.shutting_down)
                .is_break()
            {
                return;
            }
            let _permit = lease.commit();
        }
    }
}

const _: () = {
    use crate::net::port::entry::Links;
    use crate::{core::driver::route::KeyTag, manifold::client::conn::Id};
    use o3::depot::arena::linked::fifo::ends;
    use std::{mem, ptr};
    type I<'d> = Id<'d, KeyTag<0>>;
    assert!(mem::size_of::<Links<I<'_>>>() == mem::size_of::<[Option<I<'_>>; 2]>());
    assert!(mem::align_of::<Links<I<'_>>>() == mem::align_of::<Option<I<'_>>>());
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
