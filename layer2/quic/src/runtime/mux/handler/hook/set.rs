use std::marker;

use crate::conn::id;
use crate::runtime::mux::handler::Handler;
use crate::stream::Recv;

use crate::runtime::mux::handler::hook::data::{datagram, release, stream};
use crate::runtime::mux::handler::hook::life::{close, closing, early, ready};
use crate::runtime::mux::handler::hook::wire::{endpoint, ingress, packet, socket, udp};
use crate::runtime::mux::handler::hook::writable;

pub struct On;
pub struct Off;

/// Selects the handler for a connection notification at compile time.
pub trait Select<H>: super::Boundary {
    type Target;
    const ENABLED: bool;
    fn application<C>(slot: &mut Option<C>) -> Option<&mut C>;
}

impl<H> Select<H> for On {
    type Target = H;
    const ENABLED: bool = true;

    fn application<C>(slot: &mut Option<C>) -> Option<&mut C> {
        slot.as_mut()
    }
}

impl<H> Select<H> for Off {
    type Target = Self;
    const ENABLED: bool = false;

    fn application<C>(_: &mut Option<C>) -> Option<&mut C> {
        None
    }
}

pub(in crate::runtime) type Target<M, H> = <M as Select<H>>::Target;

pub(in crate::runtime) type Socket<'d, H, const ID: u8, B, I> =
    Target<<<H as Handler<'d, ID, B, I>>::Events as Dispatch<'d, H, ID, B, I>>::Socket, H>;

pub struct Set<
    E = Off,
    D = Off,
    S = Off,
    A = Off,
    R = Off,
    N = Off,
    G = Off,
    P = packet::Off,
    O = Off,
    L = Off,
    C = Off,
    W = writable::Off,
    U = udp::Off,
> {
    established: marker::PhantomData<fn() -> E>,
    datagram: marker::PhantomData<fn() -> D>,
    stream: marker::PhantomData<fn() -> S>,
    early: marker::PhantomData<fn() -> A>,
    release: marker::PhantomData<fn() -> R>,
    socket: marker::PhantomData<fn() -> N>,
    ingress: marker::PhantomData<fn() -> G>,
    packet: marker::PhantomData<fn() -> P>,
    endpoint: marker::PhantomData<fn() -> O>,
    closing: marker::PhantomData<fn() -> L>,
    close: marker::PhantomData<fn() -> C>,
    writable: marker::PhantomData<fn() -> W>,
    udp: marker::PhantomData<fn() -> U>,
}

pub trait Dispatch<'d, H, const DOMAIN: u8, B, I>
where
    H: Handler<'d, DOMAIN, B, I>,
    B: Recv,
    I: id::Temporal,
{
    type Established: Select<H, Target: ready::Sink<'d, DOMAIN, B, I, H>>;
    type Datagram: Select<H, Target: datagram::Sink<'d, DOMAIN, B, I, H>>;
    type Stream: Select<H, Target: stream::Sink<'d, DOMAIN, B, I, H>>;
    type Early: Select<H, Target: early::Sink<'d, DOMAIN, B, I, H>>;
    type Release: release::Mode<'d, H, DOMAIN, B, I>;
    type Socket: Select<H, Target: socket::Sink<'d, DOMAIN, B, I, H>>;
    type Ingress: Select<H, Target: ingress::Sink<'d, DOMAIN, B, I, H>>;
    type Packet: packet::Mode<'d, H, DOMAIN, B, I>;
    type Endpoint: Select<H, Target: endpoint::Sink<'d, DOMAIN, B, I, H>>;
    type Closing: Select<H, Target: closing::Sink<'d, DOMAIN, B, I, H>>;
    type Close: Select<H, Target: close::Sink<'d, DOMAIN, B, I, H>>;
    type Writable: writable::Mode<'d, H, DOMAIN, B, I>;
    type Udp: udp::Mode<'d, H, DOMAIN, B, I>;
}

impl<'d, H, const DOMAIN: u8, B, I, E, G, S, A, R, N, Q, P, O, L, C, W, U>
    Dispatch<'d, H, DOMAIN, B, I> for Set<E, G, S, A, R, N, Q, P, O, L, C, W, U>
where
    H: Handler<'d, DOMAIN, B, I>,
    B: Recv,
    I: id::Temporal,
    E: Select<H, Target: ready::Sink<'d, DOMAIN, B, I, H>>,
    G: Select<H, Target: datagram::Sink<'d, DOMAIN, B, I, H>>,
    S: Select<H, Target: stream::Sink<'d, DOMAIN, B, I, H>>,
    A: Select<H, Target: early::Sink<'d, DOMAIN, B, I, H>>,
    R: release::Mode<'d, H, DOMAIN, B, I>,
    N: Select<H, Target: socket::Sink<'d, DOMAIN, B, I, H>>,
    Q: Select<H, Target: ingress::Sink<'d, DOMAIN, B, I, H>>,
    P: packet::Mode<'d, H, DOMAIN, B, I>,
    O: Select<H, Target: endpoint::Sink<'d, DOMAIN, B, I, H>>,
    L: Select<H, Target: closing::Sink<'d, DOMAIN, B, I, H>>,
    C: Select<H, Target: close::Sink<'d, DOMAIN, B, I, H>>,
    W: writable::Mode<'d, H, DOMAIN, B, I>,
    U: udp::Mode<'d, H, DOMAIN, B, I>,
{
    type Established = E;
    type Datagram = G;
    type Stream = S;
    type Early = A;
    type Release = R;
    type Socket = N;
    type Ingress = Q;
    type Packet = P;
    type Endpoint = O;
    type Closing = L;
    type Close = C;
    type Writable = W;
    type Udp = U;
}
