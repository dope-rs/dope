use std::mem;

use dope::core::driver::{self, schedule::sequence};
use dope::runtime::random::{self, Domain, Namespace};

use crate::conn::{id, life::options, output::transmit::Admission};
use crate::proto::{epoch, path::Peer};
use crate::security::secrets;
use crate::{runtime::routing, wire::packet::cid};
use o3::base::cell::region;

const ROOT_DOMAIN: Domain = Namespace::new(*b"quic\0mux").fixed();
const CID_LANE: u64 = u64::from_be_bytes(*b"quic-cid");
const CID_TAIL: u64 = u64::from_be_bytes(*b"quic-lbt");
const PATH_LANE: u64 = u64::from_be_bytes(*b"quic-pth");
const RESET_LANE: u64 = u64::from_be_bytes(*b"resetpkt");
const TOKEN_LANE: u64 = u64::from_be_bytes(*b"quic-tok");

pub struct Quic;

impl random::Purpose for Quic {
    const DOMAIN: Domain = ROOT_DOMAIN;
}

/// Compile-time execution binding retained by a mux.
/// It fixes random, identity, and send ownership without a runtime policy.
#[doc(hidden)]
pub trait Binding {
    type Authority: Source;
    type Identity: id::Temporal;
}

impl Binding for id::Static {
    type Authority = Issuer<random::Process<Quic>>;
    type Identity = Self;
}

impl<'d> Binding for id::Driver<'d> {
    type Authority = Issuer<random::Root<'d, Quic>>;
    type Identity = Self;
}

/// Operations supplied by either statically or driver-bound mux randomness.
#[doc(hidden)]
pub trait Source {
    fn hash_seed<const LANE: u64>(&self) -> random::HashSeed;
    fn cid<E: routing::Encode>(&mut self, route: &E) -> Option<cid::Id>;
    fn challenge(&mut self) -> Option<[u8; 8]>;
    fn nonce(&mut self) -> Option<[u8; 8]>;
    fn reset(&mut self) -> Option<[u8; 8]>;
}

type Token = [u8; secrets::Address::WIRE_LEN];

pub(crate) trait Mint {
    fn is_enabled(&self) -> bool;
    fn try_issue(&mut self, peer: &Peer) -> Result<Token, Admission>;
}

impl Mint for () {
    fn is_enabled(&self) -> bool {
        false
    }

    fn try_issue(&mut self, _: &Peer) -> Result<Token, Admission> {
        unreachable!("issuer")
    }
}

impl<R: Source> Mint for (Option<&options::Options>, &mut R) {
    fn is_enabled(&self) -> bool {
        self.0
            .is_some_and(|cfg| cfg.security.retry_token_secret.is_some())
    }

    fn try_issue(&mut self, peer: &Peer) -> Result<Token, Admission> {
        let Some(key) = self
            .0
            .and_then(|cfg| cfg.security.retry_token_secret.as_ref())
        else {
            unreachable!("issuer")
        };
        region::Seed::scope(&mut (), |seed, ()| {
            let seen = epoch::WALL_CLOCK
                .observe(seed.token().proof())
                .map_err(Admission::Civil)?;
            let expiry = seen
                .expire(secrets::ADDRESS_TOKEN_TTL)
                .map_err(Admission::Expiry)?;
            let nonce = self.1.nonce().ok_or(Admission::ConnectionIdLimit)?;
            Ok(secrets::Address(&key.0).issue(peer, expiry, nonce))
        })
    }
}

/// The single domain-separated random auth for one mux lifetime.
/// One full-width cursor is shared by every compile-time lane.
#[doc(hidden)]
pub struct Issuer<R> {
    root: R,
    next: u64,
    exhausted: bool,
}

impl<'d> Issuer<random::Root<'d, Quic>> {
    pub(in crate::runtime) fn for_driver(
        driver: &driver::Local<'d>,
    ) -> Result<Self, sequence::Exhausted> {
        Ok(Self::new(random::Root::try_acquire(driver)?))
    }
}

impl<R> Issuer<R> {
    const fn new(root: R) -> Self {
        Self {
            root,
            next: 0,
            exhausted: false,
        }
    }

    fn take(&mut self) -> Option<u64> {
        if self.exhausted {
            return None;
        }
        let value = self.next;
        match self.next.checked_add(1) {
            Some(next) => self.next = next,
            None => self.exhausted = true,
        }
        Some(value)
    }
}

impl<R: random::Entropy<Quic>> Source for Issuer<R> {
    fn hash_seed<const LANE: u64>(&self) -> random::HashSeed {
        self.root.hash_seed::<LANE>()
    }

    fn cid<E: routing::Encode>(&mut self, route: &E) -> Option<cid::Id> {
        let input = self.take()?;
        let entropy = self.root.permute::<CID_LANE>(input).into_bytes();
        let tail = if E::LEN > routing::CONNECTION_ID_LEN {
            self.root.word::<CID_TAIL>(input).into_bytes()
        } else {
            [0; 8]
        };
        Some(route.encode(entropy, tail))
    }

    fn challenge(&mut self) -> Option<[u8; 8]> {
        let input = self.take()?;
        Some(self.root.permute::<PATH_LANE>(input).into_bytes())
    }

    fn nonce(&mut self) -> Option<[u8; 8]> {
        let input = self.take()?;
        Some(self.root.permute::<TOKEN_LANE>(input).into_bytes())
    }

    fn reset(&mut self) -> Option<[u8; 8]> {
        let input = self.take()?;
        Some(self.root.word::<RESET_LANE>(input).into_bytes())
    }
}

const _: () = assert!(routing::ENTROPY_LEN == mem::size_of::<u64>());
const _: () = assert!(mem::size_of::<Issuer<random::Process<Quic>>>() == 4 * mem::size_of::<u64>());
