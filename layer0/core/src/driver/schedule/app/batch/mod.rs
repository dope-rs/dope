use std::num::NonZero;

use o3::mem::lease;

use crate::driver::schedule::{self, app};

pub fn reserve<'turn, 'd>(
    work: app::Work<'turn, 'd>,
    limit: NonZero<usize>,
    prior: bool,
) -> schedule::Capacity<o3::mem::raw::Shared<'turn, app::Domain<'d>, lease::Open>> {
    let reserved = limit.get() - 1 + usize::from(prior);
    match o3::mem::raw::Shared::reserve(&work.state.lanes.app, reserved) {
        Some(quota) => schedule::Capacity::Available(quota),
        None => schedule::Capacity::Exhausted,
    }
}
