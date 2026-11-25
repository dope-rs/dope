use crate::runtime::mux::handler::hook::set;
use dope::core::driver::route;
use dope::core::io::datagram::Residency;
use o3::buffer;
use std::pin;

use dope::manifold::{
    app::dispatch,
    network::datagram::{self, hook},
};

use crate::conn::id;
use crate::stream;

pub enum Event<'scope, H, const DOMAIN: u8, I: id::Temporal> {
    Opened {
        handler: pin::Pin<&'scope mut H>,
        endpoint: id::Domain<I, DOMAIN>,
    },
    Finalized {
        handler: pin::Pin<&'scope mut H>,
        endpoint: id::Domain<I, DOMAIN>,
        receive: Option<Residency>,
    },
}

pub trait Sink<const DOMAIN: u8, B, D, I, H = Self>: Sized
where
    B: stream::Recv,
    D: buffer::raw::Segment,
    I: id::Temporal,
{
    fn endpoint<'scope>(event: Event<'scope, H, DOMAIN, I>);
}

impl<const DOMAIN: u8, B, D, I, H> Sink<DOMAIN, B, D, I, H> for set::Off
where
    B: stream::Recv,
    D: buffer::raw::Segment,
    I: id::Temporal,
{
    fn endpoint(_: Event<'_, H, DOMAIN, I>) {}
}

pub trait Native {
    type Hook<'d, const ID: u8, T>: dispatch::raw::Installs<
            'd,
            datagram::Endpoint<
                'd,
                route::KeyTag<ID>,
                T,
                <T::Hooks as hook::Bundle>::Buffer,
                <T::Hooks as hook::Bundle>::Send,
            >,
        > + hook::Finalize<'d, route::KeyTag<ID>, T, hook::Enabled>
    where
        T: datagram::Settlement<'d, route::KeyTag<ID>> + datagram::Install + datagram::Finalize;
}

impl Native for set::On {
    type Hook<'d, const ID: u8, T>
        = hook::Enabled
    where
        T: datagram::Settlement<'d, route::KeyTag<ID>> + datagram::Install + datagram::Finalize;
}

impl Native for set::Off {
    type Hook<'d, const ID: u8, T>
        = hook::Disabled
    where
        T: datagram::Settlement<'d, route::KeyTag<ID>> + datagram::Install + datagram::Finalize;
}
