use dope_core::driver::route::Identity;
use dope_net::link::egress::data;

use crate::network::{
    Setup,
    conn::{egress::exec, setup::Native},
    listener::conn,
    wire,
};

pub struct Bundle<'d, ID, W, B, K = (), M = exec::Fallible, N = Setup<'d>>(
    crate::Family<(&'d (), ID, W, B, K, M, N)>,
);

impl<'d, ID, W, B, K, M, N> conn::Spec<'d> for Bundle<'d, ID, W, B, K, M, N>
where
    ID: Identity,
    W: wire::Spec + 'd,
    B: data::raw::Payload<'d>,
    K: Copy,
    M: exec::Mode,
    N: Native<'d>,
{
    type Id = ID;
    type Wire = W;
    type Body = B;
    type Tag = K;
    type Mode = M;
    type Native = N;
}
