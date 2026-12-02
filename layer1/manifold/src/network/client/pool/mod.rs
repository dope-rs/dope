use std::net;

use dope_net::tcp;

use crate::{
    app::env,
    client::side,
    network::{client::Engine, wire},
    service::{bindings::failures, discover},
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
    H = failures::Root,
> = Engine<'w, 'd, ID, N, R, I, E, ENDPOINTS, discover::Silent<MAX>, X, H>;
