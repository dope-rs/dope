use crate::client::{app::connect, conn};
use crate::network::{
    connection::{pool::outbound::AddressTable, slot::types},
    wire,
};
use dope_core::{driver::schedule::ready, io::socket};
use std::convert;

use crate::client::open as opening;
use dope_core::driver::{result, route::Identity};
use o3::{base::cell::region, depot::capacity};

use crate::{
    client::attempt::{self, mode},
    service::{self, discover, pool::members, sync},
};

impl<'d, T, R, I, const N: usize, F, ID: Identity> attempt::Control<'d, T, ID>
    for service::Pool<'d, ID, T, R, I, N, F>
where
    T: dope_net::Transport,
    R: sync::Policy,
    I: Eq,
    F: discover::Driver<'d>,
{
    type Mode = mode::Service;
    type Discovery = F;
    const WAKE_ON_INSTALL: bool = <F::Feedback as discover::Access>::WAKE_ON_INSTALL;
    type Error = convert::Infallible;

    fn capacity(&self) -> capacity::Count {
        self.dials.capacity()
    }

    fn is_pending(&self) -> bool {
        self.dials.needs_poll
    }

    fn rejected(
        &mut self,
        key: attempt::Id<'d, ID>,
        error: result::SubmitError,
    ) -> result::SubmitError {
        if error.cause() == result::SubmitCause::IdentityExhausted
            && self.dials.active(key).is_some()
        {
            self.reject(key, opening::Exhaustion::Submission(error));
        }
        error
    }

    fn kill(
        &mut self,
        key: attempt::Id<'d, ID>,
        cause: Option<opening::Exhaustion>,
    ) -> Result<(), Self::Error> {
        if let Some(cause) = cause {
            let _ = self.exhaust(key, cause);
        } else {
            let update = self
                .dials
                .close(key)
                .map(|target| self.membership.cancel(target));
            if let Some(members::Update::Exhausted) = update {
                self.reject(key, opening::Exhaustion::Identity);
            } else {
                self.refresh();
            }
        }
        Ok(())
    }
}

impl<'d, T, R, I, const N: usize, F, ID: Identity> attempt::Connected<'d, T, ID, connect::Full>
    for service::Pool<'d, ID, T, R, I, N, F>
where
    T: dope_net::Transport,
    R: sync::Policy,
    I: Eq,
    F: discover::Driver<'d>,
    F::Feedback: discover::Eligibility<'d, I>,
{
    type Target = ();

    fn connected(
        &mut self,
        key: attempt::Id<'d, ID>,
        token: &region::Token<region::Identity<'d, 1>>,
    ) -> Result<attempt::Connection, Self::Error> {
        Ok(match self.attached(key, token) {
            attempt::Connection::Applied(_) => attempt::Connection::Applied(()),
            attempt::Connection::Stale => attempt::Connection::Stale,
            attempt::Connection::Disabled => attempt::Connection::Disabled,
            attempt::Connection::Retired => attempt::Connection::Retired,
            attempt::Connection::Exhausted => attempt::Connection::Exhausted,
        })
    }

    fn activation<'source, 'w, W>(
        &'source self,
        key: attempt::Id<'d, ID>,
        (): (),
        control: &types::Control<'w, 'd, ID, W>,
        addresses: &'source AddressTable<'d, ID, T::Prepared>,
        lifetime: conn::Lifetime<'d, ID>,
        ready: ready::Target<'d>,
    ) -> conn::Activation<'source, 'd, ID, Self::Receipt>
    where
        'd: 'w,
        ID: 'w,
        W: wire::Spec + 'w,
    {
        conn::Activation::new(
            key,
            self,
            socket::Prepared::view(addresses.prepared(control)),
            lifetime,
            ready,
        )
    }
}
