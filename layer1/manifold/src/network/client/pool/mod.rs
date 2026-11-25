use std::{net, pin};

use dope_core::driver::route::Identity;
use dope_net::tcp;
use crate::network::wire;
use dope_runtime::{client, topology::lending};

use crate::{
    app::{dispatch, env},
    client::{
        session,
        side,
        side::mode::Mode,
    },
    network::client::Engine,
    service::{discover, sync},
    timing,
};

/// Connection owner for one endpoint set validated during installation.
pub type Pool<
    'w,
    'd,
    ID,
    const MAX: usize,
    N,
    R,
    I = net::SocketAddr,
    E = env::Bundle<tcp::Tcp, wire::Identity, timing::Balanced>,
    const ENDPOINTS: usize = 16,
    X = side::Disabled,
> = Engine<'w, 'd, ID, N, R, I, E, ENDPOINTS, discover::Silent<MAX>, X>;

impl<'w, 'd: 'w, ID: Identity, const MAX: usize, N, R, I, E, const ENDPOINTS: usize, X>
    dispatch::raw::Install<'d> for Pool<'w, 'd, ID, MAX, N, R, I, E, ENDPOINTS, X>
where
    N: session::Target<'d, ID, MAX>,
    E: env::Spec,
    E::Wire: 'd,
    E::Transport: dope_net::Transport,
    I: Eq,
    R: sync::Policy,
    X: Mode<'d, ID>,
{
    fn install(self: pin::Pin<&mut Self>) {
        self.as_ref().wake_control();
    }
}

impl<'w, 'd: 'w, ID: Identity, N, R, I, E, const ENDPOINTS: usize, F, X>
    lending::Root<'d> for Engine<'w, 'd, ID, N, R, I, E, ENDPOINTS, F, X>
where
    N: session::Parser<'d, ID> + client::Provider<'d> + Unpin,
    E: env::Spec,
    I: Eq,
    R: sync::Policy,
    F: discover::Access,
    X: Mode<'d, ID>,
{
    type Provider = N;

    fn provider(self: pin::Pin<&Self>) -> pin::Pin<&Self::Provider> {
        pin::Pin::new(self.get_ref().session())
    }
}
