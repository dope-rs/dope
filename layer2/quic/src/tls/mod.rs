use crate::{codec, endpoint};
use dope_manifold::{chore, io::layer, worker};
use dope_tls::rustls::{self, server};
use std::{convert, ops};

mod fit;
mod hand;
mod keys;
mod space;
mod spaces;

pub(crate) use fit::Fit;
pub(crate) use hand::Hand;
pub(crate) use keys::Keys;
pub(crate) use spaces::Spaces;

/// a TLS that speaks QUIC too, or says that it does not
#[diagnostic::on_unimplemented(
    message = "`{Self}` makes no TLS for a server",
    note = "who makes records alone stands behind a handshake, as in `dope_tls::Rustls<{Self}>`"
)]
pub trait Tls: layer::Server {
    /// what a worker keeps of its datagrams: `P`, or nothing where there is no QUIC
    type Post<'d, N: worker::Nat, P: worker::Kinds<'d, N>>: worker::Kinds<'d, N, Host = P::Host>;

    /// what an endpoint of this door serves with
    fn serve(door: &Self::Door, alpn: &[&[u8]], reset: endpoint::Reset) -> Option<endpoint::Serve>;
    fn post<'d, N: worker::Nat, P: worker::Kinds<'d, N>>(post: P) -> Option<Self::Post<'d, N, P>>;
}

impl Tls for () {
    type Post<'d, N: worker::Nat, P: worker::Kinds<'d, N>> = chore::Idle<P::Host>;

    fn serve(
        door: &convert::Infallible,
        _: &[&[u8]],
        _: endpoint::Reset,
    ) -> Option<endpoint::Serve> {
        match *door {}
    }

    fn post<'d, N: worker::Nat, P: worker::Kinds<'d, N>>(_: P) -> Option<chore::Idle<P::Host>> {
        None
    }
}

impl<R> Tls for dope_tls::Rustls<R>
where
    R: layer::Maker<
            server::UnbufferedServerConnection,
            Records: layer::Records<Error = rustls::Error>,
        >,
{
    type Post<'d, N: worker::Nat, P: worker::Kinds<'d, N>> = P;

    fn serve(
        door: &dope_tls::Door,
        alpn: &[&[u8]],
        reset: endpoint::Reset,
    ) -> Option<endpoint::Serve> {
        let tls = door.offer(alpn);
        Some(endpoint::Serve { tls, reset })
    }

    fn post<'d, N: worker::Nat, P: worker::Kinds<'d, N>>(post: P) -> Option<P> {
        Some(post)
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct Opened {
    pub(crate) number: u64,
    pub(crate) frames: ops::Range<usize>,
    pub(crate) is_first: bool,
}

/// result of a handshake packet
#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) enum Got {
    Junk,
    Fine,
    Close {
        app: bool,
        code: codec::Varint,
        reason: Vec<u8>,
    },
}
