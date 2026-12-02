use dope_core::driver::{
    route::{Identity, lease},
    schedule::clock::timer,
    storage,
};

use crate::app::creation;

pub trait Contract<'d, ID: Identity> {
    type Receipt;

    fn receipt(&self) -> Self::Receipt;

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
