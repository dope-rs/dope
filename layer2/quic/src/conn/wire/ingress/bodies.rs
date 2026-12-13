use dope::manifold::network::datagram::packet;
use o3::buffer::{self, bytes::scope, resident, storage::provided};

use std::{mem, time};

use crate::wire::packet::{kind, long};
use crate::{conn, runtime::mux::auth::Boundary, security::crypto, stream};
use conn::wire::{ingress, path::local};
use frames::record;
use ingress::{events, frames};
use stream::retain;

pub(super) trait LongKind: kind::Long {
    const FRAME_KIND: frames::PacketKind;
}

impl LongKind for kind::Initial {
    const FRAME_KIND: frames::PacketKind = frames::PacketKind::INITIAL;
}

impl LongKind for kind::Handshake {
    const FRAME_KIND: frames::PacketKind = frames::PacketKind::HANDSHAKE;
}

impl LongKind for kind::ZeroRtt {
    const FRAME_KIND: frames::PacketKind = frames::PacketKind::ZERO_RTT;
}

/// Authenticated body owning the packet storage from which it was derived.
#[must_use = "an authenticated packet body must be committed or deliberately dropped"]
pub(crate) struct Packet<P: buffer::raw::Source> {
    packet: scope::Selection<P>,
    pub(super) meta: frames::PacketMeta,
    pto: Option<time::Duration>,
}

impl<P: long::Buffer> Packet<P> {
    pub(super) fn long<K: LongKind>(plain: long::Decrypted<K, P>, now: time::Instant) -> Self {
        let (pn, packet) = plain.into_bound();
        Self {
            packet,
            meta: frames::PacketMeta::new(K::FRAME_KIND, pn, now),
            pto: None,
        }
    }

    pub(super) fn one_rtt(
        opened: crypto::Opened<P>,
        now: time::Instant,
        pto: time::Duration,
    ) -> Self {
        let (pn, packet) = opened.into_bound();
        Self {
            packet,
            meta: frames::PacketMeta::new(frames::PacketKind::ONE_RTT, pn, now),
            pto: Some(pto),
        }
    }
}

impl<P: buffer::raw::Source> Packet<P> {
    pub(super) fn project(
        &self,
        routed: Option<local::Key>,
    ) -> (Option<frames::PacketCid<'_>>, &[u8]) {
        let cid = self.pto.map(|pto| frames::PacketCid {
            routed,
            bytes: self.packet.prefix(),
            pto,
        });
        (cid, self.packet.as_slice())
    }

    fn freeze(self) -> Packet<P::Output>
    where
        P: buffer::raw::Freeze,
    {
        Packet {
            packet: self.packet.freeze(),
            meta: self.meta,
            pto: self.pto,
        }
    }
}

pub(crate) trait Policy<P: long::Buffer, B: stream::Recv>: Commit<P, B>
where
    for<'a> &'a mut P: long::Sequence,
{
    type Prefix<'a>: Commit<<&'a mut P as long::Sequence>::First, B> + From<Self>
    where
        P: 'a;
}

impl<P: long::Buffer, B: stream::Recv> Policy<P, B> for ()
where
    for<'a> &'a mut P: long::Sequence,
{
    type Prefix<'a>
        = Self
    where
        P: 'a;
}

impl<
    'turn,
    'd,
    Y: resident::Payer,
    T: provided::Mutable<'d, Payer = Y, Account: retain::Retain<'d>>,
    const ADAPTIVE: bool,
> Policy<crate::Packet<'turn, 'd, T>, stream::RecvBuffer<'d, ADAPTIVE>>
    for packet::Retainer<'d, Y>
{
    type Prefix<'a>
        = Self
    where
        crate::Packet<'turn, 'd, T>: 'a;
}

/// Commits one authenticated packet with its selected payload ownership.
pub(crate) trait Commit<P: long::Buffer, B: stream::Recv>: Copy {
    fn try_process<
        'source,
        A: Boundary,
        const DOMAIN: u8,
        const TRACKED: usize,
        J: Copy,
        F: Copy,
        E: events::Sink<J, F>,
    >(
        self,
        packet: Packet<P>,
        input: &mut conn::Machine<'source, DOMAIN, B, TRACKED>,
        work: &mut conn::Workspace,
        route: (Option<local::Key>, A::Peer),
        observer: &mut events::Datagram<'_, J, F, E>,
    ) -> Result<(), conn::Error>;
}

impl<P: long::Buffer, B: stream::Recv> Commit<P, B> for () {
    fn try_process<
        'source,
        A: Boundary,
        const DOMAIN: u8,
        const TRACKED: usize,
        J: Copy,
        F: Copy,
        E: events::Sink<J, F>,
    >(
        self,
        auth: Packet<P>,
        input: &mut conn::Machine<'source, DOMAIN, B, TRACKED>,
        work: &mut conn::Workspace,
        route: (Option<local::Key>, A::Peer),
        observer: &mut events::Datagram<'_, J, F, E>,
    ) -> Result<(), conn::Error> {
        record::ingest::<A, P, DOMAIN, B, TRACKED, _, J, F, E>(
            &auth,
            input,
            work,
            route,
            (),
            observer,
        )
    }
}

impl<'d, const ADAPTIVE: bool, Y: resident::Payer, P: long::Buffer + buffer::raw::Freeze>
    Commit<P, stream::RecvBuffer<'d, ADAPTIVE>> for packet::Retainer<'d, Y>
where
    P::Output:
        packet::Backing<Storage: provided::Frozen<'d, Payer = Y, Account: retain::Retain<'d>>>,
{
    fn try_process<
        'source,
        A: Boundary,
        const DOMAIN: u8,
        const TRACKED: usize,
        J: Copy,
        F: Copy,
        E: events::Sink<J, F>,
    >(
        self,
        auth: Packet<P>,
        input: &mut conn::Machine<'source, DOMAIN, stream::RecvBuffer<'d, ADAPTIVE>, TRACKED>,
        work: &mut conn::Workspace,
        route: (Option<local::Key>, A::Peer),
        observer: &mut events::Datagram<'_, J, F, E>,
    ) -> Result<(), conn::Error> {
        let auth = auth.freeze();
        record::ingest::<A, _, DOMAIN, _, TRACKED, _, J, F, E>(
            &auth,
            input,
            work,
            route,
            (&auth.packet, self),
            observer,
        )
    }
}

const _: () = {
    assert!(mem::size_of::<Option<time::Duration>>() + mem::size_of::<usize>() <= 24);
    assert!(!mem::needs_drop::<Packet<&'static mut [u8]>>());
};
