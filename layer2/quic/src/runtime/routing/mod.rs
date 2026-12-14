//! One canonical routing format shared by QUIC CID construction and the
//! native UDP reuse-port selector.

use std::{mem, net, num::NonZero};

use crate::runtime::mux::builder::Failure;
use crate::wire::packet::cid;
use dope::core::io::datagram;
use dope::manifold::network::datagram::Source;
use dope_sys::io::socket::route::{Plan, count, selector::PrefixPlan};
use sealed::{BOOTSTRAP, PREFIX, SELECTOR};

mod dispatch;
mod encode;
mod group;
pub mod lb;
mod parts;
mod sealed;
mod spread;
use crate::runtime::mux::router::Install;
pub(in crate::runtime) use dispatch::{Dispatch, Offer, Pin, Placed};
pub use encode::Encode;
pub use group::Group;
pub(crate) use parts::Parts;
pub(crate) use sealed::Sealed;
pub use spread::Spread;

/// Unmodified entropy carried by both plain and routed connection IDs.
pub const ENTROPY_LEN: usize = 8;
/// One shard byte followed by [`ENTROPY_LEN`] bytes of entropy.
pub const CONNECTION_ID_LEN: usize = ENTROPY_LEN + 1;
const RETRY_ID_LEN: usize = CONNECTION_ID_LEN + 1;

/// Validated number of densely numbered QUIC shards.
#[derive(Clone, Copy, Eq, PartialEq)]
#[repr(transparent)]
pub struct Count(count::Count);

impl Count {
    pub const MIN: Self = Self(count::Count::MIN);

    pub const fn get(self) -> u16 {
        self.0.encode()
    }

    pub fn resolve(self, paths: usize, index: usize) -> Option<(Shard, usize)> {
        self.layout(paths)?.resolve(index)
    }

    pub(crate) fn layout(self, paths: usize) -> Option<Layout> {
        let paths = NonZero::new(paths)?;
        let capacity = usize::from(self.0.encode()).checked_mul(paths.get())?;
        Some(Layout { paths, capacity })
    }
}

pub(crate) struct Layout {
    paths: NonZero<usize>,
    capacity: usize,
}

impl Layout {
    pub(crate) const fn capacity(&self) -> usize {
        self.capacity
    }

    pub(crate) fn resolve(&self, index: usize) -> Option<(Shard, usize)> {
        if index >= self.capacity {
            return None;
        }
        let shard = Shard::from_index((index / self.paths) as u8);
        Some((shard, index % self.paths))
    }
}

impl TryFrom<u16> for Count {
    type Error = count::Error;

    fn try_from(value: u16) -> Result<Self, Self::Error> {
        Ok(Self(count::Count::try_from(value)?))
    }
}

/// The exact dense worker selected by the first byte of a routed CID.
#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
#[repr(transparent)]
pub struct Shard(u8);

impl Shard {
    const HOME: Self = Self::from_index(count::Index::ZERO.into_raw() as u8);

    pub const fn from_index(index: u8) -> Self {
        Self(index)
    }

    pub const fn index(self) -> u8 {
        self.0
    }

    fn is_home(self, id: cid::Ref<'_>) -> bool {
        Self::from_bytes::<false>(id.into_slice()) == Some(self)
    }

    pub(crate) fn from_bytes<const RETRY: bool>(bytes: &[u8]) -> Option<Self> {
        (bytes.len() == CONNECTION_ID_LEN || RETRY && bytes.len() == RETRY_ID_LEN)
            .then(|| Self(bytes[0]))
    }
}

impl From<count::Index> for Shard {
    fn from(index: count::Index) -> Self {
        Self::from_index(index.into_raw() as u8)
    }
}

impl Sealed for Shard {}
impl Sealed for (Shard, &lb::Cipher) {}
impl Sealed for Count {}

/// Compile-time local-CID auth carried by one mux.
/// Sealing prevents external fabrication of socket routing auth.
#[doc(hidden)]
pub trait LocalRoute: Sealed {
    type Native<'g>: Into<Source<'g>>;
    type Format: PeerRoute;
    type Place: Install;
    type Bound: Encode;

    fn format(&self) -> Self::Format;

    fn prefix(&self) -> Option<PrefixPlan> {
        None
    }

    #[doc(hidden)]
    fn into_local(self) -> Result<(Self::Bound, Self::Place), Failure>;
}

/// Initial CID issuance and peer routing policy for one client topology.
/// Only an explicit shard constrains peer-selected CIDs and their reuse.
#[doc(hidden)]
pub trait PeerRoute: Sealed + Copy {
    const CONNECTION_ID_LEN: usize;

    fn issue(self, entropy: [u8; ENTROPY_LEN]) -> cid::Id {
        match self.shard() {
            None => cid::Id::from_array(entropy),
            Some(shard) => {
                let mut bytes = [0_u8; CONNECTION_ID_LEN];
                bytes[0] = shard.index();
                bytes[1..].copy_from_slice(&entropy);
                cid::Id::from_array(bytes)
            }
        }
    }

    fn matches(self, cid: &cid::Id) -> bool;

    /// Retained across peer CID replacement; `None` leaves peer IDs opaque.
    fn shard(self) -> Option<Shard>;

    #[doc(hidden)]
    fn from_shard(shard: Shard) -> Option<Self>;
}

/// A local endpoint whose CIDs carry only the full entropy payload.
#[derive(Clone, Copy, Default, Eq, PartialEq)]
pub struct Plain;

impl Sealed for Plain {}

impl LocalRoute for Plain {
    type Native<'g> = net::SocketAddr;
    type Bound = Self;
    type Format = Self;
    type Place = Direct;

    fn into_local(self) -> Result<(Self, Direct), Failure> {
        Ok((self, Direct))
    }

    fn format(&self) -> Self::Format {
        *self
    }
}

impl PeerRoute for Plain {
    const CONNECTION_ID_LEN: usize = ENTROPY_LEN;

    fn matches(self, cid: &cid::Id) -> bool {
        cid.len() == Self::CONNECTION_ID_LEN
    }

    fn shard(self) -> Option<Shard> {
        None
    }

    fn from_shard(shard: Shard) -> Option<Self> {
        (shard.index() == 0).then_some(Self)
    }
}

impl PeerRoute for Shard {
    const CONNECTION_ID_LEN: usize = CONNECTION_ID_LEN;

    fn matches(self, cid: &cid::Id) -> bool {
        Self::from_bytes::<false>(cid.as_slice()) == Some(self)
    }

    fn shard(self) -> Option<Shard> {
        Some(self)
    }

    fn from_shard(shard: Shard) -> Option<Self> {
        Some(shard)
    }
}

/// A socket intent with its admitted CID format and native ownership.
pub trait Socket: Sealed + Sized {
    type Route: LocalRoute;

    fn route(&self) -> &Self::Route;
    fn local_addr(&self) -> net::SocketAddr;

    #[doc(hidden)]
    fn into_parts<'g>(self) -> Parts<'g, Self::Route>
    where
        Self: 'g;
}

pub(crate) fn framing(socket: &impl Socket) -> Option<(PrefixPlan, net::SocketAddr)> {
    socket
        .route()
        .prefix()
        .map(|prefix| (prefix, socket.local_addr()))
}

impl Socket for net::SocketAddr {
    type Route = Plain;

    fn route(&self) -> &Plain {
        &Plain
    }

    fn local_addr(&self) -> net::SocketAddr {
        *self
    }

    fn into_parts<'g>(self) -> Parts<'g, Plain>
    where
        Self: 'g,
    {
        Parts(self, Plain)
    }
}

/// One unsharded socket intent admitting direct packets and one return ticket.
pub struct Single {
    address: net::SocketAddr,
}

impl Single {
    pub const fn new(address: net::SocketAddr) -> Self {
        Self { address }
    }
}

impl Sealed for Single {}

impl Socket for Single {
    type Route = SingleRoute;

    fn route(&self) -> &SingleRoute {
        &SingleRoute(())
    }

    fn local_addr(&self) -> net::SocketAddr {
        self.address
    }

    fn into_parts<'g>(self) -> Parts<'g, SingleRoute>
    where
        Self: 'g,
    {
        Parts(self.address, SingleRoute(()))
    }
}

/// Local packet framing recovered by consuming one unsharded socket intent.
pub struct SingleRoute(());

impl Sealed for SingleRoute {}

impl LocalRoute for SingleRoute {
    type Native<'g> = net::SocketAddr;
    type Bound = Self;
    type Format = Plain;
    type Place = Direct;

    fn into_local(self) -> Result<(Self, Direct), Failure> {
        Ok((self, Direct))
    }

    fn format(&self) -> Self::Format {
        Plain
    }

    fn prefix(&self) -> Option<PrefixPlan> {
        Some(PREFIX)
    }
}

#[doc(hidden)]
pub trait Placement: Install + Sized {
    #[doc(hidden)]
    fn seed(&self, shard: Shard) -> Self;

    #[doc(hidden)]
    fn steered(self, _: Option<Count>) -> Self {
        self
    }
}

#[derive(Clone, Copy, Default, Eq, PartialEq)]
pub struct Direct;

impl Sealed for Direct {}

impl Placement for Direct {
    fn seed(&self, _: Shard) -> Self {
        Self
    }
}

pub trait Steering: Sealed {
    type Place: Placement;
    type Code: Strategy;

    fn setup<const RELAY: bool>(
        self,
        count: Count,
    ) -> (Self::Place, Self::Code, impl datagram::Steering);
}

pub trait Strategy: Sealed + Clone {
    type Bound: Encode;

    fn prepare(&self, shard: Shard, prefix: Option<PrefixPlan>) -> Result<Self::Bound, Failure>;
}

#[derive(Clone, Copy)]
pub struct Classic;

impl Sealed for Classic {}

impl Strategy for Classic {
    type Bound = Routed<Direct, Self>;

    fn prepare(&self, shard: Shard, prefix: Option<PrefixPlan>) -> Result<Self::Bound, Failure> {
        Ok(Routed::new(shard, prefix, *self))
    }
}

impl Strategy for Plain {
    type Bound = Routed<Direct>;

    fn prepare(&self, shard: Shard, _: Option<PrefixPlan>) -> Result<Self::Bound, Failure> {
        Ok(Routed::new(shard, None, *self))
    }
}

impl Steering for lb::Key {
    type Place = Direct;
    type Code = Self;

    fn setup<const RELAY: bool>(self, count: Count) -> (Direct, Self, impl datagram::Steering) {
        (Direct, self, count.0)
    }
}

impl<P: Placement> Sealed for (P, Classic) {}

impl<P: Placement> Steering for (P, Classic) {
    type Place = P;
    type Code = Classic;

    fn setup<const RELAY: bool>(self, count: Count) -> (P, Classic, impl datagram::Steering) {
        let plan = Plan::new(count.0, SELECTOR).with_boot(BOOTSTRAP);
        let plan = if RELAY {
            plan.with_prefix(PREFIX)
        } else {
            plan
        };
        (self.0.steered(Some(count)), self.1, plan)
    }
}

/// Local endpoint auth recovered only by consuming its affine binding.
pub struct Routed<P = Spread, E = Plain> {
    shard: Shard,
    prefix: Option<PrefixPlan>,
    place: P,
    code: E,
}

impl<P, E> Sealed for Routed<P, E> {}

impl<E> Routed<Direct, E> {
    fn new(shard: Shard, prefix: Option<PrefixPlan>, code: E) -> Self {
        Self {
            shard,
            prefix,
            place: Direct,
            code,
        }
    }
}

impl<P: Placement, E: Strategy> LocalRoute for Routed<P, E> {
    type Native<'g> = datagram::Lease<'g>;
    type Format = Shard;
    type Bound = E::Bound;
    type Place = P;

    fn format(&self) -> Self::Format {
        self.shard
    }

    fn prefix(&self) -> Option<PrefixPlan> {
        self.prefix
    }

    fn into_local(self) -> Result<(Self::Bound, Self::Place), Failure> {
        Ok((self.code.prepare(self.shard, self.prefix)?, self.place))
    }
}

pub struct Binding<'g, P = Spread, E = Plain> {
    socket: datagram::Lease<'g>,
    route: Routed<P, E>,
}

impl<P, E> Sealed for Binding<'_, P, E> {}

impl<P: Placement, E: Strategy> Socket for Binding<'_, P, E> {
    type Route = Routed<P, E>;

    fn route(&self) -> &Self::Route {
        &self.route
    }

    fn local_addr(&self) -> net::SocketAddr {
        self.socket.local_addr()
    }

    fn into_parts<'g>(self) -> Parts<'g, Self::Route>
    where
        Self: 'g,
    {
        Parts(self.socket.shorten(), self.route)
    }
}

const _: () = {
    assert!(RETRY_ID_LEN <= cid::Id::MAX_LEN);
    assert!(mem::size_of::<Count>() == mem::size_of::<u16>());
    assert!(mem::size_of::<Result<Count, count::Error>>() == 2 * mem::size_of::<u16>());
    assert!(mem::size_of::<Shard>() == 1);
    assert!(mem::size_of::<Plain>() == 0);
    assert!(mem::size_of::<SingleRoute>() == 0);
    assert!(!mem::needs_drop::<SingleRoute>());
    assert!(mem::size_of::<Routed<Direct>>() == mem::size_of::<(Shard, Option<PrefixPlan>)>());
    assert!(!mem::needs_drop::<Routed<Direct>>());
    assert!(
        mem::size_of::<Binding<'static, Direct>>()
            == mem::size_of::<(datagram::Lease<'static>, Shard, Option<PrefixPlan>)>()
    );
};
