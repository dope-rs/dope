use crate::{
    conn::{
        self, Reset,
        wire::{packet::Destination as _, path::reset},
    },
    errors,
    proto::{epoch, path::Peer},
    runtime::{
        endpoint::sealed::{Reservation, Storage},
        mux::{
            auth, output,
            router::{State, routing::issuer},
        },
        routing::{Encode, LocalRoute, Offer, Shard},
    },
    security::{relay::Ticket, secrets},
    stream,
    wire::packet::{
        QUIC_V1, cid,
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
        storage::inline,
        write::{
            self, Commit, Sink as _,
            consume::{self, Consume as _},
        },
    },
    mem::Rejected,
};
use std::time;

pub(in crate::runtime::mux::router) struct Reply<'a> {
    slot: Reservation<'a>,
    grant: write::raw::Grant,
}

type Allocation = Rejected<usize, alloc::Error>;

const MAX: usize = retry::prefix_len(cid::Id::MAX_LEN, cid::Id::MAX_LEN)
    + secrets::Retry::MAX_LEN
    + retry::INTEGRITY_TAG_LEN;
const _: () = assert!(MAX + Ticket::LEN <= conn::MIN_INITIAL_LEN);

pub(in crate::runtime) struct Image(inline::Bytes<MAX>);

impl Image {
    pub(in crate::runtime) fn replay(
        &self,
        outgoing: &mut Storage,
        from: &Peer,
    ) -> Result<(), Allocation> {
        let prefix = match from.ticket() {
            Some(ticket) => Value::from(ticket.as_bytes()),
            None => Value::prefix(&[]),
        };
        let pair = write::raw::Grant::pair(prefix, Value::from(&self.0));
        let len = pair.width();
        let Some(mut slot) = outgoing.reserve(1, len) else {
            return Ok(());
        };
        let bytes = match pair.try_write(slot.take_buffer()) {
            Ok(bytes) => bytes,
            Err((packet, error)) => {
                slot.recycle(packet);
                return Err(Allocation::new(len, error));
            }
        };
        slot.commit(output::Flight::suffix(from.addr(), retry::suffix(bytes, 0)));
        Ok(())
    }
}

impl<'a> Reply<'a> {
    pub(in crate::runtime::mux::router) fn failure(rejected: Allocation) -> errors::Receive {
        let (needed, error) = rejected.into_parts();
        errors::Receive::Allocation {
            error,
            requested: needed,
        }
    }

    fn try_new(
        outgoing: &'a mut Storage,
        wire_len: usize,
        needed: usize,
    ) -> Result<Option<Self>, errors::Receive> {
        let Some(mut slot) = outgoing.reserve(1, wire_len) else {
            return Ok(None);
        };
        let grant =
            slot.try_buffer(needed as u16)
                .map_err(|error| errors::Receive::Allocation {
                    error,
                    requested: needed,
                })?;
        Ok(Some(Self { slot, grant }))
    }

    fn recycle(self) {
        self.slot.recycle(self.grant.into_inner().into_inner());
    }

    fn plain<const N: usize>(self, from: Peer, tail: &[u8; N]) -> Result<(), errors::Receive> {
        let packet = match Value::try_from((self.grant, tail)) {
            Ok(packet) => packet,
            Err((grant, error)) => {
                self.slot.recycle(grant.into_inner().into_inner());
                return Err(errors::Receive::Reply(error));
            }
        };
        self.slot.commit(output::Flight::plain(from.addr(), packet));
        Ok(())
    }

    pub(in crate::runtime::mux::router) fn version(
        outgoing: &'a mut Storage,
        from: Peer,
        request: version::Unsupported<'_>,
    ) -> Result<(), errors::Receive> {
        let prefix = from.prefix();
        let wire_len = request.encoded_len() + prefix.len();
        let Some(mut reply) = Self::try_new(outgoing, wire_len, wire_len)? else {
            return Ok(());
        };
        let mut out = reply.grant.spare();
        if let Err(error) = request.header(&mut out, prefix) {
            reply.recycle();
            return Err(errors::Receive::Reply(error));
        }
        Commit::commit(out);
        reply.plain(from, &QUIC_V1.to_be_bytes())
    }

    fn random(
        &mut self,
        prefix: &[u8],
        issuer: &mut impl issuer::Source,
    ) -> Result<bool, consume::Error> {
        let mut out = self.grant.spare();
        out.write_slice(prefix)?;
        let Some(mut word) = issuer.reset() else {
            return Ok(false);
        };
        word[0] = (word[0] & 0x3f) | 0x40;
        while out.remaining() > reset::Token::LEN + word.len() {
            out.write_slice(&word)?;
            let Some(next) = issuer.reset() else {
                return Ok(false);
            };
            word = next;
        }
        let last = out.remaining().saturating_sub(reset::Token::LEN);
        out.write_slice(&word[..last])?;
        Commit::commit(out);
        Ok(true)
    }

    pub(in crate::runtime::mux::router) fn reset<'d, A, C, const DOMAIN: u8, B: stream::Recv>(
        root: &'a mut State<'d, A, C, DOMAIN, B>,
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
        let prefix = from.prefix();
        let limit = cfg
            .packet_max()
            .min(usize::from(from.max_payload().get()))
            .min(root.outgoing.bytes_capacity.saturating_sub(prefix.len()))
            .min(amp);
        if limit < 22 {
            return Ok(false);
        }
        let required = (packet.len() - 1).min(limit) + prefix.len();
        let Some(mut reply) = Self::try_new(&mut root.outgoing, required, required)? else {
            return Ok(false);
        };
        match reply.random(prefix, &mut root.binding.issuer) {
            Ok(true) => reply.plain(from, &secret.token_for(dcid))?,
            Ok(false) => reply.recycle(),
            Err(error) => {
                reply.recycle();
                return Err(errors::Receive::Reply(error));
            }
        }
        Ok(false)
    }

    fn seal(
        &mut self,
        from: &Peer,
        (odcid, dcid, scid): (cid::Ref<'_>, cid::Ref<'_>, cid::Ref<'_>),
        key: &retry::Key,
        secret: &secrets::Retry,
        scope: Option<u8>,
        expiry: epoch::TokenExpiry<'_>,
    ) -> Result<bounded::Suffix<&mut write::raw::Grant, MAX>, errors::Receive> {
        let head = if from.is_relayed() {
            &[0; Ticket::LEN][..]
        } else {
            &[]
        };
        let mut out = self.grant.spare();
        out.write_slices([head, &[odcid.length().get()], odcid.into_slice()])
            .map_err(errors::Receive::Reply)?;
        Commit::commit(out);
        let mut suffix =
            bounded::Suffix::try_start(&mut self.grant).map_err(errors::Receive::Reply)?;
        let mut out = suffix.spare();
        retry::Ref::encode_into(&mut out, QUIC_V1, dcid, scid, &[])
            .map_err(errors::Receive::Reply)?;
        secret
            .issue_into(&mut out, from, odcid, (scid, scope), expiry)
            .map_err(errors::Receive::Reply)?;
        Commit::commit(out);
        let mut aad = suffix.storage();
        aad.try_consume(head.len())
            .map_err(errors::Receive::Reply)?;
        let tag = key.tag_from_aad(aad).map_err(errors::Receive::Retry)?;
        let mut out = suffix.spare();
        out.write_slice(&tag).map_err(errors::Receive::Reply)?;
        Commit::commit(out);
        Ok(suffix)
    }

    pub(in crate::runtime::mux::router) fn retry<'d, A, C, const DOMAIN: u8, B: stream::Recv>(
        root: &'a mut State<'d, A, C, DOMAIN, B>,
        from: Peer,
        init: &long::Admission<impl buffer::raw::Source>,
        key: &retry::Key,
        secret: &secrets::Retry,
        (target, offer): (Option<Shard>, Option<Offer<'_, '_>>),
        seen: epoch::Observed<'_>,
    ) -> Result<(), errors::Receive>
    where
        A: auth::Mode<'d, DOMAIN>,
    {
        let dcid = init.dcid();
        let scid = init.scid();
        let overhead = from.overhead();
        let cid_len = <<A::LocalRoute as LocalRoute>::Bound as Encode>::LEN;
        let wire_len = retry::prefix_len(scid.len(), cid_len)
            + secrets::Retry::encoded_len(dcid)
            + retry::INTEGRITY_TAG_LEN
            + overhead;
        let start = 1 + dcid.len();
        let Some(mut reply) = Self::try_new(&mut root.outgoing, wire_len, start + wire_len)? else {
            return Ok(());
        };
        let expiry = match seen.expire(secrets::RETRY_TOKEN_TTL) {
            Ok(expiry) => expiry,
            Err(error) => {
                reply.recycle();
                return Err(errors::Receive::Expiry(error));
            }
        };
        let issued = match target {
            Some(shard) if root.binding.route.home() != Some(shard) => {
                let issuer = &mut root.binding.issuer;
                match issuer.cid(&shard) {
                    Some(cid) if cid.as_ref_id() == dcid => issuer.cid(&shard),
                    cid => cid,
                }
            }
            Some(_) | None => root
                .binding
                .next_cid(&root.table.registry, Some(dcid.into_slice()))
                .map(|issued| issued.0),
        };
        let Some(new_scid) = issued else {
            reply.recycle();
            return Err(errors::Receive::Packet(conn::Error::ConnectionIdLimit));
        };
        let suffix = match reply.seal(
            &from,
            (dcid, scid, new_scid.as_ref_id()),
            key,
            secret,
            root.binding.route.retry_scope(),
            expiry,
        ) {
            Ok(suffix) => suffix,
            Err(error) => {
                reply.recycle();
                return Err(error);
            }
        };
        let staged = offer.map(|offer| (offer, Image(inline::Bytes::from(suffix.view()))));
        let mut packet = retry::suffix(reply.grant.into_inner(), start);
        if let Some(ticket) = from.ticket()
            && let Err(error) =
                write::raw::Slice::new(packet.as_mut()).write_slice(ticket.as_bytes())
        {
            reply.slot.recycle(packet.into_inner().into_storage());
            return Err(errors::Receive::Reply(error));
        }
        reply
            .slot
            .commit(output::Flight::suffix(from.addr(), packet));
        if let Some((offer, image)) = staged {
            offer.stage(expiry, image).spend();
        }
        Ok(())
    }
}
