use std::time;

use crate::{
    conn::id,
    errors,
    runtime::{
        brand,
        mux::{self, app, auth, handler, router},
        routing::registry,
    },
    stream,
};

pub(in crate::runtime::mux) struct Set<
    'a,
    'id,
    'd,
    A: auth::Mode<'d, DOMAIN>,
    H: handler::Handler<'d, DOMAIN, B, A::Identity>,
    const DOMAIN: u8,
    B: stream::Recv,
> {
    brand: brand::Token<'a>,
    slots: registry::Scope<'a, 'id, 'd, H::Connection, DOMAIN, B, A::Session>,
    binding: &'a mut router::Binding<'d, A, DOMAIN>,
    shutdown: bool,
    now: time::Instant,
}

pub(in crate::runtime::mux) struct Selected<
    'a,
    'id,
    'd,
    A: auth::Mode<'d, DOMAIN>,
    H: handler::Handler<'d, DOMAIN, B, A::Identity>,
    const DOMAIN: u8,
    B: stream::Recv,
> {
    set: Set<'a, 'id, 'd, A, H, DOMAIN, B>,
    key: registry::Key<'id>,
}

impl<'a, 'id, 'd, A, H, const DOMAIN: u8, B> Set<'a, 'id, 'd, A, H, DOMAIN, B>
where
    A: auth::Mode<'d, DOMAIN>,
    H: handler::Handler<'d, DOMAIN, B, A::Identity>,
    B: stream::Recv,
{
    pub(super) fn new(
        brand: brand::Token<'a>,
        slots: registry::Scope<'a, 'id, 'd, H::Connection, DOMAIN, B, A::Session>,
        binding: &'a mut router::Binding<'d, A, DOMAIN>,
        shutdown: bool,
        now: time::Instant,
    ) -> Self {
        Self {
            brand,
            slots,
            binding,
            shutdown,
            now,
        }
    }

    pub(super) fn next_in<const PLANE: usize>(
        self,
    ) -> Option<Selected<'a, 'id, 'd, A, H, DOMAIN, B>> {
        let key = self.slots.front::<PLANE>()?;
        self.select::<true, PLANE>(key).ok()
    }

    fn select<const QUEUED: bool, const PLANE: usize>(
        mut self,
        key: registry::Key<'id>,
    ) -> Result<Selected<'a, 'id, 'd, A, H, DOMAIN, B>, Self> {
        if self.slots.get(key).conn.view().lifecycle().is_closing() {
            return Err(self);
        }
        if QUEUED {
            let mut entry = self.slots.entry(key);
            entry.unlink::<PLANE>();
            if PLANE == mux::APPLICATION_QUEUE {
                entry.unlink::<{ mux::STREAM_QUEUE }>();
                entry.unlink::<{ mux::DATAGRAM_QUEUE }>();
            }
        }
        Ok(Selected { set: self, key })
    }
}

impl<'a, 'id, 'd, A, H, const DOMAIN: u8, B> app::Set<'d, H, DOMAIN, B, A::Identity>
    for Set<'a, 'id, 'd, A, H, DOMAIN, B>
where
    A: auth::Mode<'d, DOMAIN>,
    H: handler::Handler<'d, DOMAIN, B, A::Identity>,
    B: stream::Recv,
{
    type Selected = Selected<'a, 'id, 'd, A, H, DOMAIN, B>;

    fn has_ready(&self) -> bool {
        !self.slots.is_empty_in::<{ mux::APPLICATION_QUEUE }>()
    }

    fn next(self) -> Option<Self::Selected> {
        self.next_in::<{ mux::APPLICATION_QUEUE }>()
    }

    fn try_select(
        self,
        handle: id::Handle<A::Identity, DOMAIN>,
    ) -> Result<Self::Selected, app::Rejected<Self>> {
        if self.shutdown {
            return Err(app::Rejected::new(self, errors::Access::Closed));
        }
        let Some(key) = self.slots.bind(self.binding.domain, handle) else {
            return Err(app::Rejected::new(self, errors::Access::InvalidHandle));
        };
        self.select::<false, { mux::APPLICATION_QUEUE }>(key)
            .map_err(|set| app::Rejected::new(set, errors::Access::Closed))
    }
}

impl<'a, 'id, 'd, A, H, const DOMAIN: u8, B> app::Selected<'d, H, DOMAIN, B, A::Identity>
    for Selected<'a, 'id, 'd, A, H, DOMAIN, B>
where
    A: auth::Mode<'d, DOMAIN>,
    H: handler::Handler<'d, DOMAIN, B, A::Identity>,
    B: stream::Recv,
{
    fn app(&mut self) -> Option<app::Connection<'_, 'd, H::Connection, DOMAIN, B, A::Identity>> {
        let handle = self.set.slots.handle(self.set.binding.domain, self.key);
        let slot = self
            .set
            .slots
            .access::<true>(self.key, self.set.brand.reborrow());
        let app = slot.connection.as_mut()?;
        Some(app::Connection::new(
            handle,
            handler::Slot::new(app, slot.conn),
        ))
    }

    fn finish(mut self) {
        router::State::<A, H::Connection, DOMAIN, B>::reconcile(
            self.set.brand,
            &mut self.set.slots,
            self.key,
            self.set.binding,
            self.set.now,
            None,
        );
    }
}
