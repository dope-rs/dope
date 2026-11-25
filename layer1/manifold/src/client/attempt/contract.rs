use std::ptr;

use dope_core::driver::{
    route::{Identity, lease},
    storage,
    schedule::clock::timer,
};

use crate::app::creation;

pub trait Contract<'d, ID: Identity> {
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

    fn identity(&self) -> Option<ptr::NonNull<()>> {
        None
    }

    fn is_runnable(&self, _: &timer::Alarm<'d>) -> bool {
        false
    }
}
