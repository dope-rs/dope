use dope_core::driver::route::Identity;
use o3::base::cell::region;

use crate::{
    client::attempt,
    service::{self, discover, sync},
};

impl<'d, T, R, I, const N: usize, F, ID: Identity> attempt::Peer<'d, T, ID>
    for service::Pool<'d, ID, T, R, I, N, F>
where
    T: dope_net::Transport,
    R: sync::Policy,
    I: Eq + Copy,
    F: discover::Eligibility<'d, I>,
{
    type Target = I;

    fn attach(
        &mut self,
        key: attempt::Id<'d, ID>,
        token: &region::Token<region::Identity<'d, 1>>,
    ) -> attempt::Connection<Self::Target> {
        match self.attached(key, token) {
            attempt::Connection::Applied(peer) => attempt::Connection::Applied(*peer),
            attempt::Connection::Stale => attempt::Connection::Stale,
            attempt::Connection::Disabled => attempt::Connection::Disabled,
            attempt::Connection::Retired => attempt::Connection::Retired,
            attempt::Connection::Exhausted => attempt::Connection::Exhausted,
        }
    }
}
