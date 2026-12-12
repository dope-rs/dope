use dope::manifold::network::datagram::packet;
use o3::buffer::{self, resident, storage::provided};

use std::{mem, ops, time};

use crate::wire::packet::{cid, kind, long};
use crate::{conn, security::crypto, stream};
use conn::wire::{ingress, path::local};
use frames::record::{self, sources};

pub(super) mod sealed;
use ingress::{events, frames};
use stream::retain;

pub(in crate::conn::wire::ingress) trait LongKind:
    kind::Long
{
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

#[derive(Clone, Copy)]
#[repr(u8)]
enum Cid {
    None,
    Short(cid::Len, time::Duration),
}

/// Authenticated body owning the packet storage from which it was derived.
#[must_use = "an authenticated packet body must be committed or deliberately dropped"]
pub(crate) struct Packet<P: buffer::raw::Source> {
    packet: P,
    pub(super) meta: frames::PacketMeta,
    body: ops::Range<usize>,
    cid: Cid,
}

impl<P: long::Buffer> Packet<P> {
    pub(in crate::conn::wire::ingress) fn long<K: LongKind>(
        plain: long::Decrypted<K, P>,
        now: time::Instant,
    ) -> Self {
        let (pn, packet, body) = plain.into_bound();
        Self {
            packet,
            meta: frames::PacketMeta::new(K::FRAME_KIND, pn, now),
            body,
            cid: Cid::None,
        }
    }

    pub(in crate::conn::wire::ingress) fn one_rtt(
        opened: crypto::Opened<P>,
        now: time::Instant,
        pto: time::Duration,
    ) -> Self {
        let width = opened.cid_len();
        let (pn, packet, body) = opened.into_parts();
        Self {
            packet,
            meta: frames::PacketMeta::new(frames::PacketKind::ONE_RTT, pn, now),
            body,
            cid: Cid::Short(width, pto),
        }
    }
}

impl<P: buffer::raw::Source> Packet<P> {
    fn freeze(self) -> Packet<P::Output>
    where
        P: buffer::raw::Freeze,
    {
        Packet {
            packet: self.packet.freeze(),
            meta: self.meta,
            body: self.body,
            cid: self.cid,
        }
    }
}

pub(crate) trait Policy<P: long::Buffer, B: stream::Recv>: Commit<P, B>
where
    for<'a> &'a mut P: long::raw::Sequence,
{
    type Prefix<'a>: Commit<<&'a mut P as long::raw::Sequence>::First, B> + From<Self>
    where
        P: 'a;
}

impl<P: long::Buffer, B: stream::Recv> Policy<P, B> for ()
where
    for<'a> &'a mut P: long::raw::Sequence,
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
> Policy<packet::Packet<'turn, 'd, T>, stream::RecvBuffer<'d, ADAPTIVE>>
    for packet::Retainer<'d, Y>
{
    type Prefix<'a>
        = Self
    where
        packet::Packet<'turn, 'd, T>: 'a;
}

/// Commits one authenticated packet with its selected payload ownership.
pub(crate) trait Commit<P: long::Buffer, B: stream::Recv>: Copy {
    fn try_process<
        'source,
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
        route: Option<local::Key>,
        observer: &mut events::Datagram<'_, J, F, E>,
    ) -> Result<(), conn::Error>;
}

impl<P: long::Buffer, B: stream::Recv> Commit<P, B> for () {
    fn try_process<
        'source,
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
        route: Option<local::Key>,
        observer: &mut events::Datagram<'_, J, F, E>,
    ) -> Result<(), conn::Error> {
        record::ingest(&auth, input, work, route, (), observer)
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
        route: Option<local::Key>,
        observer: &mut events::Datagram<'_, J, F, E>,
    ) -> Result<(), conn::Error> {
        let auth = auth.freeze();
        let source = sources::Retained::new(&auth.packet, self, auth.body.start);
        record::ingest(&auth, input, work, route, source, observer)
    }
}

const _: () = {
    assert!(mem::size_of::<Cid>() <= 24);
    assert!(!mem::needs_drop::<Packet<&'static mut [u8]>>());
};
