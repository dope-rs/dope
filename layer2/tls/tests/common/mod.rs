pub mod fiber;
pub mod native;
pub mod reply;
pub mod retry;
pub mod state;
pub mod times;

use dope::core::{
    driver::route::table::conn,
    io::transfer,
    ring::{Engine, Spec},
};
use dope::manifold::network::wire::domain;

type Reported = <Engine as Spec>::Reported;

pub(crate) const fn limits<const N: usize>() -> domain::Limits {
    domain::Limits {
        connections: conn::Capacity::fixed::<N>(),
        retained: domain::Retained::ZERO,
        resident: domain::Resident::ZERO,
        receive_len: transfer::NonZero::fixed::<{ 64 * 1024 }>(),
    }
}
