use aws_lc_rs::constant_time;
use o3::{base::time::Positive, buffer::write::Sink};
use std::{mem::MaybeUninit, net};

use subtle::ConstantTimeEq as _;
use zeroize::Zeroize as _;

use crate::{
    proto::{epoch, path},
    security::crypto::sha256::Context,
    wire::packet::cid,
};

pub(crate) const RETRY_TOKEN_TTL: Positive = Positive::from_secs::<10>();
pub(crate) const ADDRESS_TOKEN_TTL: Positive = Positive::from_secs::<{ 7 * 24 * 60 * 60 }>();
pub(super) const TOKEN_TAG_LEN: usize = 16;
const TOKEN_NONCE_LEN: usize = 8;

pub(crate) const SOCKET_ADDR_LEN: usize = 1 + 16 + 2 + 4 + 4;

/// Canonical, lossless address representation shared by every stateless
/// address capability.  Including IPv6 flow and scope prevents two local
/// interfaces with the same link-local address from sharing auth.
pub(crate) fn encode_socket_addr(addr: net::SocketAddr) -> [u8; SOCKET_ADDR_LEN] {
    let mut encoded = [0; SOCKET_ADDR_LEN];
    match addr {
        net::SocketAddr::V4(addr) => {
            encoded[0] = 4;
            encoded[1..5].copy_from_slice(&addr.ip().octets());
            encoded[17..19].copy_from_slice(&addr.port().to_be_bytes());
        }
        net::SocketAddr::V6(addr) => {
            encoded[0] = 6;
            encoded[1..17].copy_from_slice(&addr.ip().octets());
            encoded[17..19].copy_from_slice(&addr.port().to_be_bytes());
            encoded[19..23].copy_from_slice(&addr.flowinfo().to_be_bytes());
            encoded[23..27].copy_from_slice(&addr.scope_id().to_be_bytes());
        }
    }
    encoded
}

fn address(ctx: &mut Context<'_>, direct: &[u8], relayed: &[u8], peer: &path::Peer, expiry: u64) {
    let ticket = peer.ticket();
    ctx.update(if ticket.is_some() { relayed } else { direct });
    ctx.update(&encode_socket_addr(peer.addr()));
    if let Some(ticket) = ticket {
        ctx.update(ticket.as_bytes());
    }
    ctx.update(&expiry.to_be_bytes());
}

#[derive(Clone)]
pub(crate) struct Reset(pub(crate) [u8; 32]);

impl Drop for Reset {
    fn drop(&mut self) {
        self.0.as_mut_slice().zeroize();
    }
}

impl Reset {
    pub(crate) fn token_for(&self, cid: &[u8]) -> [u8; 16] {
        let mut slot = MaybeUninit::uninit();
        let mut ctx = Context::new(&mut slot, &self.0);
        ctx.update(b"qsrt");
        ctx.update(cid);
        ctx.finish()
    }
}

#[derive(Clone)]
pub struct Retry(pub(crate) [u8; 32]);

impl Drop for Retry {
    fn drop(&mut self) {
        self.0.as_mut_slice().zeroize();
    }
}

impl Retry {
    pub const fn new(secret: [u8; 32]) -> Self {
        Self(secret)
    }

    const FIXED_LEN: usize = 8 + 1 + TOKEN_TAG_LEN;
    pub(crate) const MIN_ODCID: usize = 8;
    pub(crate) const MAX_LEN: usize = Self::FIXED_LEN + cid::Id::MAX_LEN;

    pub(crate) const fn encoded_len(odcid: cid::Ref<'_>) -> usize {
        Self::FIXED_LEN + odcid.len()
    }

    pub(crate) fn issue_into<S: Sink>(
        &self,
        out: &mut S,
        peer: &path::Peer,
        odcid: cid::Ref<'_>,
        route: (cid::Ref<'_>, Option<u8>),
        expiry: epoch::TokenExpiry<'_>,
    ) -> Result<(), S::Error> {
        let expiry = expiry.unix_seconds();
        let tag = self.tag(peer, odcid, route, expiry);
        out.write_slices([
            &expiry.to_be_bytes(),
            &[odcid.length().get()],
            odcid.into_slice(),
            &tag,
        ])
    }

    pub(crate) fn present(
        &self,
        address: Option<&Self>,
        peer: &path::Peer,
        token: &[u8],
        route: (cid::Ref<'_>, Option<u8>),
        now: &epoch::Observed<'_>,
    ) -> Result<Option<Proof>, Foreign> {
        if token.is_empty() {
            return Ok(None);
        }
        let (expiry, rest) = token.split_first_chunk::<8>().ok_or(Foreign)?;
        let (body, tag) = rest.split_last_chunk::<TOKEN_TAG_LEN>().ok_or(Foreign)?;
        let expiry = u64::from_be_bytes(*expiry);
        let live = now.unix_seconds() < expiry;
        if Address::admit(token).is_ok() {
            let (Some(secret), true) = (address, live) else {
                return Ok(None);
            };
            let expected = Address(&secret.0).tag(peer, expiry, body);
            return Ok(bool::from(tag.ct_eq(&expected)).then_some(Proof::Address(Validated(()))));
        }
        let (&len, bytes) = body.split_first().ok_or(Foreign)?;
        if !live || bytes.len() < Self::MIN_ODCID || bytes.len() != usize::from(len) {
            return Err(Foreign);
        }
        let odcid = cid::Ref::new(bytes).or(Err(Foreign))?;
        let expected = self.tag(peer, odcid, route, expiry);
        constant_time::verify_slices_are_equal(tag, &expected).or(Err(Foreign))?;
        Ok(Some(Proof::Retry(Returned(odcid.into_owned()))))
    }

    pub(crate) fn attempt(&self, peer: &path::Peer, odcid: cid::Ref<'_>) -> u64 {
        let mut slot = MaybeUninit::uninit();
        let mut ctx = Context::new(&mut slot, &self.0);
        address(&mut ctx, b"qspread", b"qspread-relay", peer, 0);
        ctx.update(odcid.into_slice());
        u64::from_ne_bytes(ctx.finish())
    }

    fn tag(
        &self,
        peer: &path::Peer,
        odcid: cid::Ref<'_>,
        (cid, scope): (cid::Ref<'_>, Option<u8>),
        expiry: u64,
    ) -> [u8; TOKEN_TAG_LEN] {
        let mut slot = MaybeUninit::uninit();
        let mut ctx = Context::new(&mut slot, &self.0);
        address(&mut ctx, b"qretrytok", b"qretrytok-relay", peer, expiry);
        ctx.update(&[odcid.length().get()]);
        ctx.update(odcid.into_slice());
        ctx.update(&[cid.length().get()]);
        ctx.update(cid.into_slice());
        if let Some(home) = scope {
            ctx.update(&[home]);
        }
        ctx.finish()
    }
}

/// Stateless NEW_TOKEN auth borrowing the retained secret. The fixed-width
/// wire value uses a domain distinct from Retry so the two Initial-token
/// capabilities stay distinct when an operator rotates one shared secret.
pub(crate) struct Address<'secret>(pub(crate) &'secret [u8; 32]);

pub(crate) struct Validated(());

pub(crate) struct Returned(cid::Id);

pub(crate) enum Proof {
    Retry(Returned),
    Address(Validated),
}

impl Proof {
    pub(crate) fn original(self) -> Option<cid::Id> {
        match self {
            Self::Retry(Returned(odcid)) => Some(odcid),
            Self::Address(Validated(())) => None,
        }
    }
}

pub(crate) struct Foreign;

impl Address<'_> {
    pub(crate) fn admit(token: &[u8]) -> Result<(), Foreign> {
        if matches!(token.len(), 0 | Self::PLAIN_LEN | Self::WIRE_LEN) {
            Ok(())
        } else {
            Err(Foreign)
        }
    }

    const PLAIN_LEN: usize = 8 + TOKEN_TAG_LEN;

    pub(crate) const WIRE_LEN: usize = Self::PLAIN_LEN + TOKEN_NONCE_LEN;

    pub(crate) fn issue(
        &self,
        peer: &path::Peer,
        expiry: epoch::TokenExpiry<'_>,
        nonce: [u8; TOKEN_NONCE_LEN],
    ) -> [u8; Address::WIRE_LEN] {
        let expiry = expiry.unix_seconds();
        let tag = self.tag(peer, expiry, &nonce);
        let mut wire = [0; Address::WIRE_LEN];
        wire[..8].copy_from_slice(&expiry.to_be_bytes());
        wire[8..16].copy_from_slice(&nonce);
        wire[16..].copy_from_slice(&tag);
        wire
    }

    fn tag(&self, peer: &path::Peer, expiry: u64, nonce: &[u8]) -> [u8; TOKEN_TAG_LEN] {
        let mut slot = MaybeUninit::uninit();
        let mut ctx = Context::new(&mut slot, self.0);
        address(&mut ctx, b"qnewtoken", b"qnewtoken-relay", peer, expiry);
        ctx.update(nonce);
        ctx.finish()
    }
}

const _: () = assert!(Address::WIRE_LEN < Retry::FIXED_LEN + Retry::MIN_ODCID);
