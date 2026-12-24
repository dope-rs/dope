use crate::wire;
use dope::{random, timer};
use dope_manifold::desk;
use o3::proof::region;
use std::{convert, marker};

pub(crate) const DEPTH: usize = 64;
const PAUSE: timer::Span = timer::Span::ms(1_000);

/// the queue between `Seek` and `Lane`, one group per name server
pub struct Lookup<P>(marker::PhantomData<P>);

impl<P> desk::Pool for Lookup<P> {
    type Query = wire::Question;
    type Reply = wire::Half;
    type Fault = crate::Fault;
    type Pin = convert::Infallible;
    type Own = ();
    const DEPTH: usize = DEPTH;
    const ENDLESS: bool = false;
    const MOST: u32 = 0;
    const UP: usize = 0;
    const RETRY: desk::Retry = desk::Retry::new(PAUSE, PAUSE);
    const WARM: bool = false;
}

impl<P> Lookup<P> {
    pub fn desk<'d, R>(
        seed: region::Sprout<'d, R>,
        servers: &crate::Servers,
        salt: random::Salt,
    ) -> (desk::Desk<'d, Self>, desk::Dial<'d, Self>) {
        let list = servers.as_ref();
        let (mut names, dial) = desk::Desk::open(seed, list.len(), salt, ());
        for (at, server) in list.iter().enumerate() {
            use std::slice::from_ref;
            let Some(group) = names.group(at) else {
                use dope_sys::kernel::raw::Native;
                Native::invalid(format_args!("name server {at}"))
            };
            group.aim(&mut names, from_ref(server), None);
        }
        (names, dial)
    }
}
