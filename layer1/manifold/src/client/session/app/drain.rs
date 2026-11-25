use dope_core::driver::route::Identity;
use o3::base::cell::region;

use crate::client::app;

pub struct Ready;

/// Selects a drain remainder only where the concrete session proves it valid.
pub trait Mode<'d, ID: Identity, N> {
    fn select<'a>(
        owner: &N,
        barrier: app::Barrier<'a, 'd, ID>,
        region: &mut region::Token<region::Identity<'d>>,
    ) -> app::Drain<'a, 'd, ID>;
}

impl<'d, ID: Identity, N> Mode<'d, ID, N> for Ready {
    fn select<'a>(
        _: &N,
        barrier: app::Barrier<'a, 'd, ID>,
        _: &mut region::Token<region::Identity<'d>>,
    ) -> app::Drain<'a, 'd, ID> {
        barrier.ready()
    }
}
