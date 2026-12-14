pub mod peer;
pub mod protocol;
pub mod receive;
pub mod recovery;
pub mod retry;
pub mod routing;
pub mod runtime;
pub mod suite;

use dope::core::driver::route::{Identity, KeyTag};
use dope::core::ring::{Engine, Spec};
use o3::{base::cell::region, buffer::resident};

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

#[pin_project::pin_project]
#[derive(dope::Application)]
pub(crate) struct Peers<S, C> {
    #[pin]
    #[app(control)]
    pub server: S,
    #[pin]
    #[app(control)]
    pub client: C,
}

#[pin_project::pin_project]
#[derive(dope::Application)]
pub(crate) struct ClientRoot<S, C> {
    #[pin]
    #[app]
    pub server: S,
    #[pin]
    #[app(control)]
    pub client: C,
}
