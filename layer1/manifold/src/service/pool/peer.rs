use crate::client::{app::connect, conn};
use crate::network::{
    connection::{pool::outbound::AddressTable, slot::types},
    wire,
};
use dope_core::driver::route::Identity;
use dope_core::driver::schedule::ready;
use o3::base::cell::region;

use crate::{
    client::attempt,
    service::{self, discover, sync},
};

impl<'d, T, R, I, const N: usize, F, ID: Identity> attempt::Connected<'d, T, ID, connect::Peer>
    for service::Pool<'d, ID, T, R, I, N, F>
where
    T: dope_net::Transport,
    R: sync::Policy,
    I: Eq + Copy,
    F: discover::Driver<'d>,
    F::Feedback: discover::Eligibility<'d, I>,
{
    type Target = I;

    fn connected(
        &mut self,
        key: attempt::Id<'d, ID>,
        token: &region::Token<region::Identity<'d, 1>>,
    ) -> Result<attempt::Connection<Self::Target>, Self::Error> {
        Ok(match self.attached(key, token) {
            attempt::Connection::Applied(peer) => attempt::Connection::Applied(*peer),
            attempt::Connection::Stale => attempt::Connection::Stale,
            attempt::Connection::Disabled => attempt::Connection::Disabled,
            attempt::Connection::Retired => attempt::Connection::Retired,
            attempt::Connection::Exhausted => attempt::Connection::Exhausted,
        })
    }

    fn activation<'source, 'w, W>(
        &'source self,
        _: attempt::Id<'d, ID>,
        target: Self::Target,
        _: &types::Control<'w, 'd, ID, W>,
        _: &'source AddressTable<'d, ID, T::Prepared>,
        lifetime: conn::Lifetime<'d, ID>,
        ready: ready::Target<'d>,
    ) -> (I, conn::Id<'d, ID>, ready::Target<'d>)
    where
        'd: 'w,
        ID: 'w,
        W: wire::Spec + 'w,
    {
        (target, lifetime.connection(), ready)
    }
}
