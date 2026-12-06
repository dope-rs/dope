use fibers::{dope, fiber_fn};

#[fiber_fn('d)]
pub(crate) async fn attributed<'d>() {}
