use crate::runtime::mux::handler::hook::set;
use dope::core::io::datagram::Residency;
use std::pin;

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

pub trait Sink<'d, const DOMAIN: u8, B, I, H = Self>: Sized
where
    B: stream::Recv,
    I: id::Temporal,
{
    fn endpoint<'scope>(event: Event<'scope, H, DOMAIN, I>);
}

impl<'d, const DOMAIN: u8, B, I, H> Sink<'d, DOMAIN, B, I, H> for set::Off
where
    B: stream::Recv,
    I: id::Temporal,
{
    fn endpoint(_: Event<'_, H, DOMAIN, I>) {}
}
