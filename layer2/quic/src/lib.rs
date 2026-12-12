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

use dope::core::dope_sys::table::token::host;
use dope::core::driver::retained::flight::Arena;
use dope::core::driver::route;
use dope::manifold::network::datagram::packet::Packet;
use o3::{
    base::cell::region,
    buffer::{bytes::bounded, resident, storage::provided},
};

type Reported = <Arena as host::raw::Drain>::Reported;
type Path<const ID: u8> = <route::KeyTag<ID> as route::Identity>::Path;
type Domains = (resident::Domain, resident::Domain);
type Seed<'d, const ID: u8> = region::Seed<'d, Path<ID>>;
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
