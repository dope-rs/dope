use crate::{
    conn::{
        Reset,
        life::options,
        wire::{packet::Destination as _, path::reset},
    },
    errors,
    proto::{epoch, path::Peer},
    runtime::{
        endpoint,
        mux::{
            auth, output,
            router::{State, routing::issuer},
        },
    },
    security::{relay::Ticket, secrets},
    stream,
    wire::packet::{
        QUIC_V1,
        long::{self, retry},
        version,
    },
};
use issuer::Source as _;
use o3::{
    alloc,
    buffer::{
        self,
        bytes::bounded::{self, Value},
        storage,
        write::{Append, Sink as _},
    },
};
use std::{num::NonZero, time};

pub(in crate::runtime::mux::router) struct Reply<'a> {
    slot: endpoint::raw::Reservation<'a>,
    needed: usize,
}

impl<'a> Reply<'a> {
    fn try_new(
        outgoing: &'a mut endpoint::raw::Storage,
        wire_len: usize,
        needed: usize,
    ) -> Result<Option<(Self, Vec<u8>)>, errors::Receive> {
        let Some(mut slot) = outgoing.reserve(1, wire_len) else {
            return Ok(None);
        };
        let bytes = slot
            .try_buffer(needed)
            .map_err(|error| errors::Receive::Allocation {
                error,
                requested: needed,
            })?;
        Ok(Some((Self { slot, needed }, bytes)))
    }

    fn reject(self, packet: Vec<u8>, error: alloc::Error) -> errors::Receive {
        self.slot.recycle(packet);
        errors::Receive::Allocation {
            error,
            requested: self.needed,
        }
    }

    fn plain(self, from: Peer, packet: storage::NonEmpty<Vec<u8>>) {
        // SAFETY: this privately constructed version or reset reply fits the native UDP bound.
        let packet = Value::from_raw(unsafe { bounded::raw::Input::new(packet) });
        self.slot.commit(output::Flight::plain(from.addr(), packet));
    }

    pub(in crate::runtime::mux::router) fn version(
        outgoing: &'a mut endpoint::raw::Storage,
        from: Peer,
        request: version::Unsupported<'_>,
    ) -> Result<(), errors::Receive> {
        let wire_len = request.encoded_len() + from.overhead();
        let Some((reply, mut out)) = Self::try_new(outgoing, wire_len, wire_len)? else {
            return Ok(());
        };
        if let Some(ticket) = from.ticket()
            && let Err(error) = out.write_slice(ticket.as_bytes())
        {
            return Err(reply.reject(out, error));
        }
        let packet = match request.encode(out, 0xc0) {
            Ok(packet) => packet,
            Err((packet, error)) => return Err(reply.reject(packet, error)),
        };
        // SAFETY: Decoded CIDs and the admitted prefix bound this packet by 552 bytes.
        reply.plain(from, packet);
        Ok(())
    }
    pub(in crate::runtime::mux::router) fn reset<'d, A, C, const DOMAIN: u8, B: stream::Recv>(
        root: &mut State<'d, A, C, DOMAIN, B>,
        server: Option<&A::Server>,
        from: Peer,
        packet: &[u8],
        dcid: Option<&[u8]>,
        now: time::Instant,
    ) -> Result<bool, errors::Receive>
    where
        A: auth::Mode<'d, DOMAIN>,
    {
        if let Some(token) = reset::Token::from_tail(packet)
            && matches!(root.table.detect(from, token, now), Reset::Accept)
        {
            return Ok(true);
        }
        let Some(dcid) = dcid else { return Ok(false) };
        let Some(cfg) = server.map(A::config) else {
            return Ok(false);
        };
        let cfg = cfg.0;
        let Some(secret) = cfg.security.stateless_reset_secret.as_ref() else {
            return Ok(false);
        };
        if packet.len() < 23 {
            return Ok(false);
        }
        let Some(amp) = packet.len().checked_mul(3) else {
            return Ok(false);
        };
        let overhead = from.overhead();
        let limit = cfg
            .packet_max()
            .min(usize::from(from.max_payload().get()))
            .min(root.outgoing.bytes_capacity.saturating_sub(overhead))
            .min(amp);
        if limit < 22 {
            return Ok(false);
        }
        let len = NonZero::<usize>::MIN.saturating_add((packet.len() - 1).min(limit) - 1);
        let prefix = NonZero::<usize>::MIN.saturating_add(len.get() - reset::Token::LEN - 1);
        let required = len.get() + overhead;
        let Some((reply, reset)) = Reply::try_new(&mut root.outgoing, required, required)? else {
            return Ok(false);
        };
        let mut reset =
            match storage::NonEmpty::try_resize(reset, prefix.saturating_add(overhead), 0) {
                Ok(reset) => reset,
                Err(rejected) => {
                    let (packet, error) = rejected.into_parts();
                    return Err(reply.reject(packet, error));
                }
            };
        if let Err(issuer::Exhausted::Exhausted) = root.binding.issuer.reset(&mut reset[overhead..])
        {
            reply.slot.recycle(reset.into_storage());
            return Ok(false);
        }
        if let Some(ticket) = from.ticket() {
            reset[..overhead].copy_from_slice(ticket.as_bytes());
        }
        let first = &mut reset[overhead];
        *first = (*first & 0x3f) | 0x40;
        if let Err(error) = Append::from(&mut reset).write_slice(&secret.token_for(dcid)) {
            return Err(reply.reject(reset.into_storage(), error));
        }
        // SAFETY: this exact reset ends at len + overhead, bounded by the
        // original u16 UDP admission; the issuer only mutates its existing prefix.
        reply.plain(from, reset);
        Ok(false)
    }
    pub(in crate::runtime::mux::router) fn retry<
        'd,
        A: auth::Mode<'d, DOMAIN>,
        C,
        const DOMAIN: u8,
        B: stream::Recv,
    >(
        root: &'a mut State<'d, A, C, DOMAIN, B>,
        from: Peer,
        cfg: &options::Options,
        init: &long::Admission<impl buffer::raw::Source>,
        key: &retry::Key,
        secret: &secrets::Retry,
        expiry: epoch::TokenExpiry<'_>,
    ) -> Result<(), errors::Receive> {
        let dcid = init.dcid();
        let Some((new_scid, _)) = root
            .binding
            .next_cid(&root.table.registry, Some(dcid.into_slice()))
        else {
            return Ok(());
        };
        let scid = init.scid();
        let length = init.datagram_len();
        let outgoing = &mut root.outgoing;
        let Some(amp) = length.checked_mul(3) else {
            return Ok(());
        };
        let overhead = from.overhead();
        let Some(amp_cap) = length
            .checked_add(overhead)
            .and_then(|bytes| bytes.checked_mul(3))
        else {
            return Ok(());
        };
        let limit = cfg.packet_max().min(amp);
        let len = retry::Suffix::prefix_len(scid, new_scid.as_ref_id())
            + secrets::Retry::encoded_len(dcid)
            + retry::INTEGRITY_TAG_LEN;
        let wire_len = len + overhead;
        if len > limit || wire_len > outgoing.bytes_capacity || wire_len > amp_cap {
            return Ok(());
        }
        let prefix = 1 + dcid.len();
        let required = prefix + wire_len;
        let Some((reply, mut storage)) = Self::try_new(outgoing, wire_len, required)? else {
            return Ok(());
        };
        if from.is_relayed()
            && let Err(error) = storage.write_slice(&[0; Ticket::LEN])
        {
            return Err(reply.reject(storage, error));
        }
        if let Err(error) = storage.write_slices([&[dcid.length().get()], dcid.into_slice()]) {
            return Err(reply.reject(storage, error));
        }
        let mut storage =
            match retry::Suffix::encode_into(storage, QUIC_V1, scid, new_scid.as_ref_id(), &[]) {
                Ok(storage) => storage,
                Err(rejected) => {
                    let (storage, error) = rejected.into_parts();
                    return Err(reply.reject(storage, error));
                }
            };
        if let Err(error) = secret.issue_into(
            &mut storage.append(),
            &from,
            dcid,
            new_scid.as_ref_id(),
            expiry,
        ) {
            return Err(reply.reject(storage.into_storage(), error));
        }
        let tag = match key.tag_from_aad(&storage.storage()[overhead..]) {
            Ok(tag) => tag,
            Err(error) => {
                reply.slot.recycle(storage.into_storage());
                return Err(errors::Receive::Retry(error));
            }
        };
        if let Err(error) = storage.append().write_slice(&tag) {
            return Err(reply.reject(storage.into_storage(), error));
        }
        if let Some(ticket) = from.ticket()
            && let Err(error) = storage.try_prepend(ticket.as_bytes())
        {
            return Err(reply.reject(storage.into_storage(), error));
        }
        // SAFETY: The admitted packet and fixed relay prefix fit the native signed bound.
        let storage = Value::from_raw(unsafe { bounded::raw::Input::new(storage) });
        reply
            .slot
            .commit(output::Flight::suffix(from.addr(), storage));
        Ok(())
    }
}
