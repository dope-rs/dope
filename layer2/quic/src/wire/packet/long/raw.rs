use std::{
    mem::{self, MaybeUninit},
    num::NonZero,
};

use dope::manifold::network::datagram::packet::{Head, Packet};
use o3::buffer::write::consume;
use o3::buffer::{self, storage::provided};

use crate::security::{
    crypto::{self, error, op},
    qkdf::origin,
};
use crate::wire::packet::header::widths;
use crate::wire::packet::long::{Admission, Datagram, Decrypted, Initial, Proof, Protected, Route};
use crate::wire::packet::{self, cid, decode, header, kind, long};
use crate::{conn, wire::varint};

/// # Safety
/// Successful operations lend the exact initialized prefix and retain the disjoint suffix.
/// `take(len)` lends exactly `len` bytes while preserving the original storage borrow.
pub unsafe trait Sequence: AsRef<[u8]> + Sized {
    type First: long::Buffer;

    fn first(self) -> Result<long::Parsed<Self::First>, decode::Error> {
        let read = long::Read::first(self.as_ref())?;
        Ok(read.bind(self.take(read.len)?))
    }

    fn take(self, len: NonZero<usize>) -> Result<Self::First, decode::Error>;
}

// SAFETY: try_take retains this packet's original prefix loan and disjoint suffix.
unsafe impl<'a, 'turn, 'd, T: provided::Mutable<'d>> Sequence for &'a mut Packet<'turn, 'd, T> {
    type First = Head<'a, 'turn, 'd, T::Prefix<'a>>;

    fn take(self, len: NonZero<usize>) -> Result<Self::First, decode::Error> {
        self.try_take(len).map_err(decode::Error::Packet)
    }
}

// SAFETY: the checked split lends the original prefix and retains its disjoint tail.
unsafe impl<'a> Sequence for &'a mut &mut [u8] {
    type First = &'a mut [u8];

    fn take(self, len: NonZero<usize>) -> Result<Self::First, decode::Error> {
        consume::Error::check(len.get(), self.len()).map_err(decode::Error::Packet)?;
        let (head, tail) = mem::take(self).split_at_mut(len.get());
        *self = tail;
        Ok(head)
    }
}

pub(super) fn fields<P: buffer::raw::Source>(admit: &Admission<P>) -> (packet::Ids<'_>, &[u8]) {
    // SAFETY: the decoded route and token belong to this unchanged datagram.
    let input = unsafe { admit.packet.as_ref().get_unchecked(admit.route.start..) };
    let token = unsafe { input.get_unchecked(admit.route.token.clone()) };
    (
        packet::Ids {
            input,
            dcid: admit.route.dcid,
            scid: admit.route.scid,
        },
        token,
    )
}

pub(super) fn open<P: buffer::raw::Mutable>(
    mut admit: Admission<P>,
    key: &crypto::Key<kind::Initial, origin::Peer, op::Open>,
) -> Result<(Admission<Datagram<P>>, Option<error::Error>), conn::Error> {
    let dcid = admit.route.dcid;
    let mut failure = None;
    loop {
        let start = admit.route.start;
        let len = admit.route.len.saturating_add(start);
        // SAFETY: the decoded extent belongs to this unchanged datagram owner.
        let packet = unsafe { admit.packet.as_mut().get_unchecked_mut(start..len.get()) };
        let plain = Protected::<kind::Initial, _>::new(
            packet,
            Proof {
                scid: admit.route.scid,
                pn_offset: admit.route.pn_offset,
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
                            packet: admit.packet,
                            initial: Some(Initial { len, number, body }),
                        },
                        route: admit.route,
                    },
                    failure,
                ));
            }
            Err(error) if error.is_skippable() => error,
            Err(error) => return Err(error.into()),
        };
        let bytes = admit.packet.as_ref();
        // SAFETY: decryption does not change the admitted first packet's CID bytes.
        let original = unsafe { dcid.get(bytes) };
        match Route::next(bytes, len.get(), original) {
            Ok(Some(route)) => {
                failure.get_or_insert(error);
                admit.route = route;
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

// SAFETY: shared access forwards the original source unchanged; cursor mutation is exclusive.
unsafe impl<P: buffer::raw::Source> buffer::raw::Source for Datagram<P> {}

pub(super) fn scid<K: kind::Long, P: buffer::raw::Source>(
    packet: &Protected<K, P>,
) -> cid::Ref<'_> {
    // SAFETY: parsing binds the decoded extent to this exact stable source.
    unsafe { packet.proof.scid.get(packet.packet.as_ref()) }
}

pub(super) fn body<K: kind::Long, P: buffer::raw::Source>(packet: &Decrypted<K, P>) -> &[u8] {
    // SAFETY: successful open_long admitted this range in this unchanged stable source.
    unsafe { packet.packet.as_ref().get_unchecked(packet.body.clone()) }
}

pub(crate) struct Fields<'wire> {
    pub(crate) version: u32,
    pub(crate) dcid: cid::Ref<'wire>,
    pub(crate) scid: cid::Ref<'wire>,
    pub(crate) token: Option<&'wire [u8]>,
    pub(crate) packet_number: widths::Encoding,
}

impl Fields<'_> {
    pub(crate) fn header_len<K: kind::Long>(&self, payload: u16) -> usize {
        let width = widths::Width::from_pn(self.packet_number).get();
        let token = match self.token {
            Some(bytes) => varint::VarInt::width(bytes.len()) + bytes.len(),
            None => 0,
        };
        let length = width + usize::from(payload) + conn::TAG_LEN;
        7 + self.dcid.len()
            + self.scid.len()
            + token
            + width
            + varint::VarInt::width(length).max(K::MIN_LENGTH_WIDTH.into_usize())
    }

    /// # Safety
    /// The original fit admits this exact kind, fields and padded payload in a
    /// u16 packet, and out retains its complete header region.
    pub(crate) unsafe fn write<K: kind::Long, const RANGE: usize>(
        self,
        out: &mut [MaybeUninit<u8>],
        payload: u16,
    ) -> header::Layout<K> {
        let token = match self.token {
            Some(bytes) => varint::VarInt::from_u16(bytes.len() as u16).pack(),
            None => Default::default(),
        };
        let width = widths::Width::from_pn(self.packet_number);
        let length = width.get() + usize::from(payload) + conn::TAG_LEN;
        let length =
            varint::pack_minimum(varint::VarInt::from_u16(length as u16), K::MIN_LENGTH_WIDTH);
        let first = packet::FORM_LONG | packet::FIXED_BIT | K::TYPE | (width.get() as u8 - 1);
        let number = self.packet_number.number().get().to_be_bytes();
        let slices = [
            &[first][..],
            &self.version.to_be_bytes(),
            &[self.dcid.length().get()],
            self.dcid.into_slice(),
            &[self.scid.length().get()],
            self.scid.into_slice(),
            token.as_ref(),
            self.token.unwrap_or_default(),
            length.as_ref(),
            &number[8 - width.get()..],
        ];
        let mut pointer = out.as_mut_ptr().cast::<u8>();
        if RANGE != 0 {
            // SAFETY: the retained region contains the complete maximum header.
            pointer = unsafe { pointer.add(out.len()) };
        }
        let mut parts = slices.into_iter();
        let mut len = 0;
        while let Some(part) = if RANGE == 0 {
            parts.next()
        } else {
            parts.next_back()
        } {
            // SAFETY: every partial sum fits this same admitted header region.
            unsafe {
                if RANGE != 0 {
                    pointer = pointer.sub(part.len());
                }
                pointer.copy_from_nonoverlapping(part.as_ptr(), part.len());
                if RANGE == 0 {
                    pointer = pointer.add(part.len());
                }
            }
            len += part.len();
        }
        header::Layout::new(self.packet_number, len - width.get())
    }
}

const _: () = assert!(usize::BITS >= 64);
