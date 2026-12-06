pub mod recovery;

pub mod retry;

pub mod receive;

pub mod peer;
pub mod protocol;
pub mod suite;

pub mod routing;
pub mod runtime;

use dope::core::dope_sys::table::token::host;
use dope::core::driver::retained::flight::Arena;
use dope_quic::{
    proto::datagram::Sealed,
    runtime::endpoint::{self, owner},
};

type Reported = <Arena as host::raw::Drain>::Reported;

type PooledClient<'d, 'pool, H> = endpoint::Endpoint<
    'd,
    1,
    H,
    Vec<u8>,
    endpoint::Idle,
    owner::Owned,
    endpoint::Native<'d, 1, H, Vec<u8>, Sealed<'pool>>,
>;
