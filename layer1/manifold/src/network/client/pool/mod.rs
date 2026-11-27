use std::{net, pin};

use dope_core::driver::route::Identity;
use dope_net::tcp;
use crate::network::wire;
use dope_core::topology::lending;

use crate::{
    app::env,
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

impl<'w, 'd: 'w, ID: Identity, N, R, I, E, const ENDPOINTS: usize, F, X>
    lending::Root<'d> for Engine<'w, 'd, ID, N, R, I, E, ENDPOINTS, F, X>
where
    N: session::Parser<'d, ID> + lending::Root<'d> + Unpin,
    E: env::Spec,
    I: Eq,
    R: sync::Policy,
    F: discover::Access,
    X: Mode<'d, ID>,
{
    type Provider = N::Provider;

    fn provider(self: pin::Pin<&Self>) -> pin::Pin<&Self::Provider> {
        lending::Root::provider(pin::Pin::new(self.get_ref().session()))
    }
}
