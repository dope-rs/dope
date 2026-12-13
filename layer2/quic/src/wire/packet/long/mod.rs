use crate::security::crypto::error;
pub(in crate::wire::packet) use sealed::Sealed;
use sealed::{Layout, Prefix};
use std::{marker, mem, num::NonZero, ops};

use crate::wire::packet::header;
use crate::{Head, Packet};
use o3::buffer::write::consume;
use o3::buffer::{self, bytes::scope, storage::provided};
use o3::mem::Rejected;

use crate::security::crypto::{self, op};
use crate::wire::packet::{cid, decode, kind};
use crate::{
    conn,
    security::qkdf::{self, origin},
};

mod fields;
pub(crate) use fields::Fields;
pub(in crate::wire::packet) use sealed::Ids;
pub mod retry;
mod sealed;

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

pub trait Sequence: Sealed + AsRef<[u8]> + Sized {
    type First: Buffer;

    fn first(self) -> Result<Parsed<Self::First>, decode::Error> {
        let read = Read::first(self.as_ref())?;
        Ok(read.bind(self.take(read.len)?))
    }

    fn take(self, len: NonZero<usize>) -> Result<Self::First, decode::Error>;
}

impl<'a, 'turn, 'd, T: provided::Mutable<'d>> Sequence for &'a mut Packet<'turn, 'd, T> {
    type First = Head<'a, 'turn, 'd, T::Prefix<'a>>;

    fn take(self, len: NonZero<usize>) -> Result<Self::First, decode::Error> {
        self.try_take(len).map_err(decode::Error::Packet)
    }
}

impl<'a> Sequence for &'a mut &mut [u8] {
    type First = &'a mut [u8];

    fn take(self, len: NonZero<usize>) -> Result<Self::First, decode::Error> {
        consume::Error::take_mut(self, len.get()).map_err(decode::Error::Packet)
    }
}

pub trait Buffer: buffer::raw::Mutable + Sized {}

impl Buffer for &mut [u8] {}

impl<'d, T: provided::Mutable<'d>> Buffer for Packet<'_, 'd, T> {}

impl<'d, T: provided::Mutable<'d>> Buffer for Head<'_, '_, 'd, T> {}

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
    ids: sealed::Ends,
    pn_offset: NonZero<usize>,
}

pub(crate) const fn is_initial_size(len: usize) -> bool {
    len >= conn::MIN_INITIAL_LEN
}

struct Route {
    start: usize,
    ids: sealed::Ends,
    token: ops::Range<usize>,
    pn_offset: NonZero<usize>,
    len: NonZero<usize>,
}

impl Route {
    fn new(read: Layout<'_, ops::Range<usize>>, start: usize) -> Self {
        Self {
            start,
            ids: read.ids.ends(),
            token: start + read.token.start..start + read.token.end,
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
            let prefix = Prefix::decode(input)?;
            let first = prefix.first;
            match prefix.kind {
                Type::Initial => Route::new(prefix.initial()?.complete()?, 0),
                Type::ZeroRtt | Type::Handshake => {
                    let dcid = prefix.ids.dcid();
                    let next = prefix.plain()?.complete()?.packet_len.get();
                    Route::next(input, next, dcid)?.ok_or(decode::Error::Type { first })?
                }
                Type::Retry => return Err(decode::Error::Type { first }),
            }
        };
        Ok(Self { packet, route })
    }
}

impl<P: AsRef<[u8]>> Admission<P> {
    fn ids(&self) -> Ids<'_> {
        Ids::new(
            &self.packet.as_ref()[self.route.start..self.route.token.start],
            self.route.ids,
        )
    }

    pub fn dcid(&self) -> cid::Ref<'_> {
        self.ids().dcid()
    }

    pub fn scid(&self) -> cid::Ref<'_> {
        self.ids().scid()
    }

    pub fn token(&self) -> &[u8] {
        &self.packet.as_ref()[self.route.token.clone()]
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
        let mut failure = None;
        loop {
            let start = self.route.start;
            let len = self.route.len.saturating_add(start);
            let packet = &mut self.packet.as_mut()[start..len.get()];
            let plain = Protected::<kind::Initial, _>::new(
                packet,
                Proof {
                    ids: self.route.ids,
                    pn_offset: self.route.pn_offset,
                },
            )
            .decrypt(key, 0);
            let error = match plain {
                Ok(plain) => {
                    let (number, opened) = plain.into_bound();
                    let (_, body) = opened.into_parts();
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
                Err(error) if error.is_skippable() => error,
                Err(error) => return Err(error.into()),
            };
            let original = self.dcid();
            match Route::next(self.packet.as_ref(), len.get(), original) {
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
    ) -> Option<Result<Decrypted<kind::Initial, <&'a mut P as Sequence>::First>, decode::Error>>
    where
        &'a mut P: Sequence,
    {
        let Initial { len, number, body } = self.initial.take()?;
        Some((&mut self.packet).take(len).map(|packet| {
            let Ok(packet) = scope::Selection::try_range(packet, body) else {
                unreachable!("initial")
            };
            Decrypted {
                packet,
                packet_number: number,
                marker: marker::PhantomData,
            }
        }))
    }
}

impl<P: buffer::raw::Source> AsRef<[u8]> for Datagram<P> {
    fn as_ref(&self) -> &[u8] {
        self.packet.as_ref()
    }
}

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
        Ids::new(self.packet.as_ref(), self.proof.ids).scid()
    }
}

impl<K: kind::Long, P: buffer::raw::Mutable> Protected<K, P> {
    pub fn decrypt<O: qkdf::KeyOrigin>(
        self,
        key: &crypto::Key<K, O, op::Open>,
        next: u64,
    ) -> Result<Decrypted<K, P>, error::Error> {
        let (number, packet) = key
            .open_long(self.packet, self.proof.pn_offset, next)
            .map_err(Rejected::discard)?;
        Ok(Decrypted {
            packet,
            packet_number: number,
            marker: marker::PhantomData,
        })
    }
}

pub struct Decrypted<K: kind::Long, P> {
    packet: scope::Selection<P>,
    packet_number: header::Number,
    marker: marker::PhantomData<fn() -> K>,
}

impl<K: kind::Long, P: buffer::raw::Source> Decrypted<K, P> {
    pub fn number(&self) -> u64 {
        self.packet_number.get()
    }

    pub fn body(&self) -> &[u8] {
        self.packet.as_slice()
    }

    pub fn into_parts(self) -> (u64, P, ops::Range<usize>) {
        let (packet, body) = self.packet.into_parts();
        (self.packet_number.get(), packet, body)
    }

    pub(crate) fn into_bound(self) -> (header::Number, scope::Selection<P>) {
        (self.packet_number, self.packet)
    }
}

const _: () = assert!(usize::BITS >= 64);
const _: () = assert!(mem::size_of::<Proof>() <= 16);
const _: () = assert!(mem::size_of::<Admission<&[u8]>>() == mem::size_of::<&[u8]>() + 48);
