use crate::network::{listener::native, wire};
use dope_core::driver::settings;

use crate::{
    app::env::{self, quota},
    timing,
};

pub struct Bundle<T, W, D, F = D, A = quota::Standard, N = native::Fixed>(
    crate::Family<(T, W, D, F, A, N)>,
);

impl<T, W, D, F, A, N> env::Spec for Bundle<T, W, D, F, A, N>
where
    T: dope_net::Transport,
    W: wire::Spec,
    D: settings::Profile,
    F: timing::Policy,
    A: quota::Policy,
    N: native::Policy,
{
    type Transport = T;
    type Wire = W;
    type Native = N;
    type Driver = D;
    type Timing = F;
    type Admission = A;
}
