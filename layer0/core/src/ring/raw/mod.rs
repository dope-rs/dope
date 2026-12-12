use dope_sys::{
    engine::{self, ring::config::Config},
    table::permit,
};
use dope_uring::Backend;
use o3::{alloc, mem::slot::Occupied};

use crate::{driver::life::native::host::Host, ring::Engine};

mod register;
mod release;
mod socket;

type Cleanup = dope_uring::Retained<Host>;
type Release = dope_uring::Release<Host>;
type Buffers = <Engine<Host> as engine::Buffer>::Context;

impl engine::Source<Host> for Backend {
    type Backend = Engine<Host>;
}

impl<G, F> engine::raw::Create<Host, G, F> for Backend
where
    Host: Config<G>,
    F: From<alloc::Error> + From<crate::Primary> + From<crate::ReleasePrimary>,
{
    type Receive = <Backend as permit::Source>::Queue<
        <Host as Config<G>>::Generation,
        <Host as Config<G>>::Index,
    >;
    type Cleanup = Cleanup;
    type Release = Release;

    unsafe fn try_new<'p>(
        config: &G,
        recovery: &'p mut engine::raw::Recovery<Cleanup, Release>,
    ) -> Result<
        (Engine<Host>, Buffers, Self::Receive),
        engine::Rejected<F, Occupied<'p, Cleanup>, Occupied<'p, Release>>,
    > {
        let (ring, tuning, context, receive) =
            unsafe { Backend::try_new::<Host, G, F>(config, recovery) }?;
        Ok((Engine::new(ring, tuning), context, receive))
    }
}
