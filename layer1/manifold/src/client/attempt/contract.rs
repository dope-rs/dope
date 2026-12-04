use std::marker::PhantomData;

use dope_core::driver::{
    route::{Identity, lease},
    schedule::clock::timer,
    storage,
};

use crate::{
    app::creation,
    client::attempt::{Completion, Id},
    service::{self, discover, sync},
};

pub trait Contract<'d, ID: Identity> {
    type Receipt;

    fn reported<'source>(
        &'source self,
        key: Id<'d, ID>,
    ) -> Completion<'source, 'd, ID, Self::Receipt>;

    fn claim(
        &self,
        store: &mut storage::Context<'_, 'd>,
    ) -> Result<lease::Claim<'d, ID>, creation::Error>
    where
        ID: 'd,
    {
        store
            .reborrow()
            .try_reserve::<ID>()
            .map_err(creation::Error::Route)
    }

    fn is_runnable(&self, _: &timer::Alarm<'d>) -> bool {
        false
    }
}

impl<'d, T, R, I, const N: usize, F, ID: Identity> Contract<'d, ID>
    for service::Pool<'d, ID, T, R, I, N, F>
where
    T: dope_net::Transport,
    R: sync::Policy,
    I: Eq,
    F: discover::Driver<'d>,
{
    type Receipt = ();

    fn reported<'source>(
        &'source self,
        key: Id<'d, ID>,
    ) -> Completion<'source, 'd, ID, Self::Receipt> {
        Completion {
            key,
            source: (),
            owner: PhantomData,
        }
    }
}
