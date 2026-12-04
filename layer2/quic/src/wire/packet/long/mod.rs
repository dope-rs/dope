use crate::security::crypto::error;
use layout::{Layout, Prefix};
use std::{marker, mem, num::NonZero, ops};

use crate::wire::packet::header;
use dope::manifold::network::datagram::packet;
use o3::buffer::write::consume;
use o3::buffer::{self, storage::provided};

use crate::security::crypto::{self, op};
use crate::wire::packet::{cid, decode, kind};
use crate::{
    conn,
    security::qkdf::{self, origin},
};

mod layout;
pub mod raw;
pub mod retry;

#[derive(Clone, Copy, PartialEq, Eq)]
pub struct Plain<'wire, const ZERO_RTT: bool> {
    pub version: u32,
    pub dcid: cid::Ref<'wire>,
    pub scid: cid::Ref<'wire>,
    pub length: usize,
}

impl<'wire, const ZERO_RTT: bool> Plain<'wire, ZERO_RTT> {
    pub fn decode(input: &'wire [u8]) -> Result<Self, decode::Error> {
        let kind = if ZERO_RTT {
            Type::ZeroRtt
        } else {
            Type::Handshake
        };
        let layout = Prefix::decode(input)?.ensure(kind)?.plain()?.complete()?;
        Ok(Self {
            version: super::QUIC_V1,
            dcid: layout.ids.dcid(),
            scid: layout.ids.scid(),
            length: layout.length,
        })
    }
}

pub trait Buffer: buffer::raw::Mutable + Sized {}

impl Buffer for &mut [u8] {}

impl<'d, T: provided::Mutable<'d>> Buffer for packet::Packet<'_, 'd, T> {}

impl<'d, T: provided::Mutable<'d>> Buffer for packet::Head<'_, '_, 'd, T> {}

#[repr(u8)]
#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Type {
    Initial,
    ZeroRtt,
    Handshake,
    Retry,
}

impl Type {
    const KINDS: [Self; 4] = [Self::Initial, Self::ZeroRtt, Self::Handshake, Self::Retry];

    fn decode(first: u8) -> Result<Self, decode::Error> {
        if first & super::FORM_LONG == 0 {
            return Err(decode::Error::Form { first });
        }
        if first & super::FIXED_BIT == 0 {
            return Err(decode::Error::Fixed { first });
        }
        let bits = (first & super::LONG_TYPE_MASK) >> 4;
        Ok(Self::KINDS[usize::from(bits)])
    }
}

#[derive(Clone, Copy)]
struct Proof {
    scid: cid::Span,
    pn_offset: NonZero<usize>,
}

/// Whether a prefix has the routing shape of a QUIC Initial.
pub(crate) fn has_initial_form(input: &[u8]) -> bool {
    matches!(input.first(), Some(&first) if first & 0xb0 == super::FORM_LONG)
}

pub(crate) const fn is_initial_size(len: usize) -> bool {
    len >= conn::MIN_INITIAL_LEN
}

struct Route {
    start: usize,
    dcid: cid::Span,
    scid: cid::Span,
    token: ops::Range<usize>,
    pn_offset: NonZero<usize>,
    len: NonZero<usize>,
}

impl Route {
    fn new(read: Layout<'_, ops::Range<usize>>, start: usize) -> Self {
        Self {
            start,
            dcid: read.ids.dcid,
            scid: read.ids.scid,
            token: read.token,
            pn_offset: read.pn_offset,
            len: read.packet_len,
        }
    }

    fn next(
        input: &[u8],
        mut start: usize,
        dcid: cid::Ref<'_>,
    ) -> Result<Option<Self>, decode::Error> {
        while start < input.len() {
            let prefix = Prefix::decode(&input[start..])?;
            let same = prefix.ids.dcid() == dcid;
            match prefix.kind {
                Type::Initial => {
                    let read = prefix.initial()?.complete()?;
                    if same {
                        return Ok(Some(Self::new(read, start)));
                    }
                    start += read.packet_len.get();
                }
                Type::ZeroRtt | Type::Handshake => {
                    start += prefix.plain()?.complete()?.packet_len.get();
                }
                Type::Retry => break,
            }
        }
        Ok(None)
    }
}

/// A minimum-sized server Initial owning its decoded datagram.
#[must_use = "validated Initial storage must be consumed or deliberately dropped"]
pub struct Admission<P> {
    packet: P,
    route: Route,
}

impl<P: buffer::raw::Source> Admission<P> {
    pub fn try_new(packet: P) -> Result<Self, decode::Error> {
        let route = {
            let input = packet.as_ref();
            if !is_initial_size(input.len()) {
                return Err(decode::Error::Size {
                    actual: input.len(),
                    minimum: conn::MIN_INITIAL_LEN,
                });
            }
            let prefix = Prefix::decode(input)?.ensure(Type::Initial)?;
            Route::new(prefix.initial()?.complete()?, 0)
        };
        Ok(Self { packet, route })
    }

    pub fn dcid(&self) -> cid::Ref<'_> {
        // SAFETY: admission retains the exact source whose CID extent was decoded.
        unsafe {
            self.route
                .dcid
                .get(self.packet.as_ref().get_unchecked(self.route.start..))
        }
    }

    pub fn scid(&self) -> cid::Ref<'_> {
        // SAFETY: admission retains the exact source whose CID extent was decoded.
        unsafe {
            self.route
                .scid
                .get(self.packet.as_ref().get_unchecked(self.route.start..))
        }
    }

    pub fn token(&self) -> &[u8] {
        // SAFETY: construction admitted this token in the retained stable source.
        unsafe {
            self.packet
                .as_ref()
                .get_unchecked(self.route.start..)
                .get_unchecked(self.route.token.clone())
        }
    }

    pub(crate) fn datagram_len(&self) -> usize {
        self.packet.as_ref().len()
    }

    pub(crate) fn is_single(&self) -> bool {
        self.route.start == 0 && self.route.len.get() == self.packet.as_ref().len()
    }

    pub fn into_inner(self) -> P {
        self.packet
    }
}

impl<P: buffer::raw::Mutable> Admission<P> {
    pub fn decrypt(
        mut self,
        key: &crypto::Key<kind::Initial, origin::Peer, op::Open>,
    ) -> Result<(Admission<Datagram<P>>, Option<error::Error>), conn::Error> {
        let dcid = self.route.dcid;
        let mut failure = None;
        loop {
            let start = self.route.start;
            let len = self.route.len.saturating_add(start);
            // SAFETY: the decoded extent belongs to this unchanged datagram owner.
            let packet = unsafe { self.packet.as_mut().get_unchecked_mut(start..len.get()) };
            let plain = Protected::<kind::Initial, _>::new(
                packet,
                Proof {
                    scid: self.route.scid,
                    pn_offset: self.route.pn_offset,
                },
            )
            .decrypt(key, 0);
            let error = match plain {
                Ok(plain) => {
                    let (number, _, body) = plain.into_bound();
                    let body = start + body.start..start + body.end;
                    return Ok((
                        Admission {
                            packet: Datagram {
                                packet: self.packet,
                                initial: Some(Initial { len, number, body }),
                            },
                            route: self.route,
                        },
                        failure,
                    ));
                }
                Err(
                    error @ (error::Error::Decrypt(_)
                    | error::Error::Sample { .. }
                    | error::Error::Number { .. }),
                ) => error,
                Err(error) => return Err(error.into()),
            };
            let bytes = self.packet.as_ref();
            // SAFETY: decryption does not change the admitted first packet's CID bytes.
            let original = unsafe { dcid.get(bytes) };
            match Route::next(bytes, len.get(), original) {
                Ok(Some(route)) => {
                    failure.get_or_insert(error);
                    self.route = route;
                }
                Ok(None) | Err(_) => {
                    let error = match failure {
                        Some(first) => first,
                        None => error,
                    };
                    return Err(error.into());
                }
            }
        }
    }
}

struct Initial {
    len: NonZero<usize>,
    number: header::Number,
    body: ops::Range<usize>,
}

/// Original datagram retaining its already authenticated first Initial, if any.
pub struct Datagram<P> {
    packet: P,
    initial: Option<Initial>,
}

impl<P> Datagram<P> {
    pub(crate) const fn protected(packet: P) -> Self {
        Self {
            packet,
            initial: None,
        }
    }

    pub fn into_inner(self) -> P {
        self.packet
    }

    pub fn initial<'a>(
        &'a mut self,
    ) -> Option<Result<Decrypted<kind::Initial, <&'a mut P as raw::Sequence>::First>, decode::Error>>
    where
        &'a mut P: raw::Sequence,
    {
        use raw::Sequence as _;

        let Initial { len, number, body } = self.initial.take()?;
        Some((&mut self.packet).take(len).map(|packet| Decrypted {
            packet,
            packet_number: number,
            body,
            marker: marker::PhantomData,
        }))
    }
}

impl<P: buffer::raw::Source> AsRef<[u8]> for Datagram<P> {
    fn as_ref(&self) -> &[u8] {
        self.packet.as_ref()
    }
}

// SAFETY: shared access forwards the original source unchanged; cursor mutation is exclusive.
unsafe impl<P: buffer::raw::Source> buffer::raw::Source for Datagram<P> {}

/// A protected long header refined to its encoded packet kind.
pub enum Parsed<P> {
    Initial(Protected<kind::Initial, P>),
    ZeroRtt(Protected<kind::ZeroRtt, P>),
    Handshake(Protected<kind::Handshake, P>),
}

/// A protected long header bound to its owner and packet kind.
pub struct Protected<K: kind::Long, P> {
    packet: P,
    proof: Proof,
    marker: marker::PhantomData<fn() -> K>,
}

#[derive(Clone, Copy)]
enum Shape {
    Initial,
    ZeroRtt,
    Handshake,
}

#[derive(Clone, Copy)]
struct Read {
    proof: Proof,
    len: NonZero<usize>,
    shape: Shape,
}

impl Read {
    fn bind<P>(self, packet: P) -> Parsed<P> {
        match self.shape {
            Shape::Initial => Parsed::Initial(Protected::new(packet, self.proof)),
            Shape::ZeroRtt => Parsed::ZeroRtt(Protected::new(packet, self.proof)),
            Shape::Handshake => Parsed::Handshake(Protected::new(packet, self.proof)),
        }
    }

    fn first(input: &[u8]) -> Result<Self, decode::Error> {
        let prefix = Prefix::decode(input)?;
        match prefix.kind {
            Type::Initial => Ok(prefix.initial()?.into_read(Shape::Initial)),
            Type::ZeroRtt => Ok(prefix.plain()?.into_read(Shape::ZeroRtt)),
            Type::Handshake => Ok(prefix.plain()?.into_read(Shape::Handshake)),
            Type::Retry => Err(decode::Error::Type {
                first: prefix.first,
            }),
        }
    }
}

impl<P: buffer::raw::Source> Parsed<P> {
    pub fn parse(packet: P) -> Result<Self, decode::Error> {
        let input = packet.as_ref();
        let read = Read::first(input)?;
        let wire = input.len();
        let total = read.len;
        if total.get() != wire {
            consume::Error::check(total.get(), wire).map_err(decode::Error::Packet)?;
            return Err(decode::Error::Trailing {
                packet: total,
                datagram: wire,
            });
        }
        Ok(read.bind(packet))
    }

    pub fn kind(&self) -> Type {
        match self {
            Self::Initial(_) => Type::Initial,
            Self::ZeroRtt(_) => Type::ZeroRtt,
            Self::Handshake(_) => Type::Handshake,
        }
    }

    pub fn scid(&self) -> cid::Id {
        self.scid_ref().into_owned()
    }

    pub(crate) fn scid_ref(&self) -> cid::Ref<'_> {
        match self {
            Self::Initial(packet) => packet.scid_ref(),
            Self::ZeroRtt(packet) => packet.scid_ref(),
            Self::Handshake(packet) => packet.scid_ref(),
        }
    }
}

impl<K: kind::Long, P> Protected<K, P> {
    fn new(packet: P, proof: Proof) -> Self {
        Self {
            packet,
            proof,
            marker: marker::PhantomData,
        }
    }
}

impl<K: kind::Long, P: buffer::raw::Source> Protected<K, P> {
    pub fn scid(&self) -> cid::Id {
        self.scid_ref().into_owned()
    }

    fn scid_ref(&self) -> cid::Ref<'_> {
        // SAFETY: parsing binds the decoded extent to this exact stable source.
        unsafe { self.proof.scid.get(self.packet.as_ref()) }
    }
}

impl<K: kind::Long, P: buffer::raw::Mutable> Protected<K, P> {
    pub fn decrypt<O: qkdf::KeyOrigin>(
        mut self,
        key: &crypto::Key<K, O, op::Open>,
        next: u64,
    ) -> Result<Decrypted<K, P>, error::Error> {
        let (number, body) = key.open_long(self.packet.as_mut(), self.proof.pn_offset, next)?;
        Ok(Decrypted {
            packet: self.packet,
            packet_number: number,
            body,
            marker: marker::PhantomData,
        })
    }
}

pub struct Decrypted<K: kind::Long, P> {
    packet: P,
    packet_number: header::Number,
    body: ops::Range<usize>,
    marker: marker::PhantomData<fn() -> K>,
}

impl<K: kind::Long, P: buffer::raw::Source> Decrypted<K, P> {
    pub fn number(&self) -> u64 {
        self.packet_number.get()
    }

    pub fn body(&self) -> &[u8] {
        // SAFETY: successful open_long admitted this range in this exact
        // stable owner, whose extent cannot change through shared access.
        unsafe { self.packet.as_ref().get_unchecked(self.body.clone()) }
    }

    pub fn into_parts(self) -> (u64, P, ops::Range<usize>) {
        (self.packet_number.get(), self.packet, self.body)
    }

    pub(crate) fn into_bound(self) -> (header::Number, P, ops::Range<usize>) {
        (self.packet_number, self.packet, self.body)
    }
}

const _: () = assert!(usize::BITS >= 64);
const _: () = assert!(mem::size_of::<Proof>() <= 16);
const _: () = assert!(mem::size_of::<Admission<&[u8]>>() == mem::size_of::<&[u8]>() + 48);
