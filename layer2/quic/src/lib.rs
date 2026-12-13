pub mod client;
pub mod conn;
pub mod errors;
pub mod proto;
pub mod runtime;
pub mod security;
#[doc(hidden)]
pub mod stream;
pub mod wire;

pub use aws_lc_rs;
pub use dope_tls;
pub use dope_tls::config;
pub use rustls;

use dope::core::{
    driver::route,
    ring::{Engine, Spec},
};
use dope::manifold::network::datagram::packet::Dispatch;
use o3::{
    base::cell::region,
    buffer::{bytes::bounded, pool::borrowed::Frozen, resident, storage::provided},
};

use runtime::endpoint::{self, owner, udp};
use std::num::NonZero;

type Host<
    'd,
    const ID: u8,
    H,
    B = Vec<u8>,
    A = endpoint::Idle,
    M = owner::Owned,
    Q = Frozen<'d>,
    U = udp::Off,
> = endpoint::Endpoint<'d, ID, endpoint::Bundle<H, A, M, endpoint::Native<'d, ID, H, B, Q, U>>>;

type Reported = <Engine as Spec>::Reported;
type Contributor = (NonZero<u32>, u32, NonZero<u64>);
type Path<const ID: u8> = <route::KeyTag<ID> as route::Identity>::Path;
type Domains = (resident::Domain, resident::Domain);
type Seed<'d, const ID: u8> = region::Seed<'d, Path<ID>>;
type Packet<'turn, 'd, T> = provided::raw::Turn<'turn, 'd, T, Dispatch>;
type Head<'a, 'turn, 'd, T> =
    provided::raw::Turn<'turn, 'd, T, Dispatch, &'a mut Packet<'turn, 'd, ()>>;
type Inbound<'turn, 'd, const ID: u8> = Packet<
    'turn,
    'd,
    bounded::Value<
        provided::raw::Slice<
            &'d mut [u8],
            provided::raw::Owner<'d, provided::raw::Paid<Path<ID>>, ()>,
        >,
    >,
>;
