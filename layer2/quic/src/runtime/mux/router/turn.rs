use std::{ops, pin, time};

use crate::{
    conn::id,
    errors,
    runtime::{brand, mux, routing::registry::Scope},
    stream,
};
use mux::{auth, handler, router};

pub(crate) struct Turn<
    'a,
    'd,
    A: auth::Mode<'d, DOMAIN>,
    H: handler::Handler<'d, DOMAIN, B, A::Identity>,
    const DOMAIN: u8,
    B: stream::Recv,
> {
    pub(in crate::runtime::mux) state: &'a mut router::State<'d, A, H::Connection, DOMAIN, B>,
    pub(in crate::runtime::mux) handler: pin::Pin<&'a mut H>,
}

impl<
    'a,
    'd,
    A: auth::Mode<'d, DOMAIN>,
    H: handler::Handler<'d, DOMAIN, B, A::Identity>,
    const DOMAIN: u8,
    B: stream::Recv,
> Turn<'a, 'd, A, H, DOMAIN, B>
{
    pub(crate) fn new(mux: pin::Pin<&'a mut router::Router<'d, H, DOMAIN, B, A>>) -> Self {
        let mux = mux.project();
        Self {
            state: mux.state,
            handler: mux.handler,
        }
    }

    pub(in crate::runtime::mux) fn try_remove(
        &mut self,
        handle: id::Handle<A::Identity, DOMAIN>,
        now: time::Instant,
    ) -> Result<(), errors::Access> {
        brand::Token::with_mut(self, |scope, turn| {
            let domain = turn.state.binding.domain;
            Scope::with(&mut turn.state.registry, |slots| {
                let key = slots
                    .bind(domain, handle)
                    .ok_or(errors::Access::InvalidHandle)?;
                slots.close(key, domain, turn.handler.as_mut(), scope, now);
                Ok(())
            })
        })
    }

    pub(in crate::runtime::mux) fn remove_at(&mut self, index: usize, now: time::Instant) -> bool {
        brand::Token::with_mut(self, |scope, turn| {
            let domain = turn.state.binding.domain;
            Scope::with(&mut turn.state.registry, |slots| {
                let Some(key) = slots.resolve(index) else {
                    return false;
                };
                slots.close(key, domain, turn.handler.as_mut(), scope, now);
                true
            })
        })
    }

    pub(in crate::runtime::mux) fn clear(&mut self, now: time::Instant) -> usize {
        let len = self.registry.capacity();
        let mut removed = 0;
        for index in 0..len {
            if self.remove_at(index, now) {
                removed += 1;
            }
        }
        removed
    }
}

impl<
    'd,
    A: auth::Mode<'d, DOMAIN>,
    H: handler::Handler<'d, DOMAIN, B, A::Identity>,
    const DOMAIN: u8,
    B: stream::Recv,
> ops::Deref for Turn<'_, 'd, A, H, DOMAIN, B>
{
    type Target = router::State<'d, A, H::Connection, DOMAIN, B>;

    fn deref(&self) -> &Self::Target {
        self.state
    }
}

impl<
    'd,
    A: auth::Mode<'d, DOMAIN>,
    H: handler::Handler<'d, DOMAIN, B, A::Identity>,
    const DOMAIN: u8,
    B: stream::Recv,
> ops::DerefMut for Turn<'_, 'd, A, H, DOMAIN, B>
{
    fn deref_mut(&mut self) -> &mut Self::Target {
        self.state
    }
}
