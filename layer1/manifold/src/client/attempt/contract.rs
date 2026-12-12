use dope_core::driver::{route::Identity, schedule::clock::timer};

use crate::service::{self, discover, sync};

pub trait Contract<'d, ID: Identity> {
    type Receipt;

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
}
