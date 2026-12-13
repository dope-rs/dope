pub mod recovery;

pub mod retry;

pub mod receive;

pub mod peer;
pub mod protocol;
pub mod suite;

pub mod routing;
pub mod runtime;

use dope::core::driver::route::{Identity, KeyTag};
use dope::core::ring::{Engine, Spec};
use dope_quic::runtime::endpoint::{self, owner};
use o3::{
    base::cell::region,
    buffer::{pool::borrowed::Frozen, resident},
};

type Reported = <Engine as Spec>::Reported;
type Domains = (resident::Domain, resident::Domain);
type Seed<'d, const ID: u8> = region::Seed<'d, <KeyTag<ID> as Identity>::Path>;
type Routes<'d> = (Seed<'d, 0>, Seed<'d, 1>, Seed<'d, 2>);

pub(crate) fn routes(seed: region::Seed<'_, ((), ())>) -> Routes<'_> {
    let (routes, first) = seed.split().1.split();
    let (routes, second) = routes.split();
    let (_, third) = routes.split();
    (first.rank::<0>(), second.rank::<1>(), third.rank::<2>())
}

type PooledClient<'d, 'pool, H> =
    crate::Host<'d, 1, H, Vec<u8>, endpoint::Idle, owner::Owned, Frozen<'pool>>;
