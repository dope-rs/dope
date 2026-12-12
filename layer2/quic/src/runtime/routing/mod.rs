//! One canonical routing format shared by QUIC CID construction and the
//! native UDP reuse-port selector.

use std::{mem, net, num::NonZero};

use dope::core::io::datagram;
use dope::manifold::network::datagram::Source;
use dope_sys::io::socket::route::{
    Plan, count,
    selector::{Bootstrap, PrefixPlan, Selector},
};

use crate::security::relay::Ticket;
use crate::wire::packet::{self, cid};

mod parts;
mod sealed;
mod spread;
pub(crate) use parts::Parts;
pub(crate) use sealed::Sealed;
pub use spread::Spread;
pub(crate) use spread::{Placed, Turn};

/// Unmodified entropy carried by both plain and routed connection IDs.
pub const ENTROPY_LEN: usize = 8;
/// One shard byte followed by [`ENTROPY_LEN`] bytes of entropy.
pub const CONNECTION_ID_LEN: usize = ENTROPY_LEN + 1;

const SHORT_KEY_OFFSET: u8 = 1;
const LONG_LENGTH_OFFSET: u8 = 5;
const LONG_KEY_OFFSET: u8 = 6;
const SHORT_MINIMUM_LEN: u8 = SHORT_KEY_OFFSET + CONNECTION_ID_LEN as u8;
const LONG_MINIMUM_LEN: u8 = LONG_KEY_OFFSET + CONNECTION_ID_LEN as u8 + 1;

const SELECTOR: Selector = Selector::fixed::<
    0,
    { packet::FORM_LONG },
    SHORT_KEY_OFFSET,
    SHORT_MINIMUM_LEN,
    LONG_LENGTH_OFFSET,
    { CONNECTION_ID_LEN as u8 },
    LONG_KEY_OFFSET,
    LONG_MINIMUM_LEN,
>();

const BOOTSTRAP: Bootstrap = Bootstrap::fixed::<
    1,
    { packet::QUIC_V1 },
    0xe0,
    { packet::FORM_LONG | packet::FIXED_BIT },
    8,
    { packet::MAX_CONNECTION_ID_LEN as u8 },
>();

const PREFIX: PrefixPlan = PrefixPlan::fixed::<
    { Ticket::LEN as u8 },
    { packet::FORM_LONG | packet::FIXED_BIT },
    { Ticket::MARKERS[0] },
    { Ticket::MARKERS[1] },
>();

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
    pub const fn from_index(index: u8) -> Self {
        Self(index)
    }

    pub const fn index(self) -> u8 {
        self.0
    }

    fn from_bytes(bytes: &[u8]) -> Option<Self> {
        (bytes.len() == CONNECTION_ID_LEN).then(|| Self(bytes[0]))
    }
}

impl From<count::Index> for Shard {
    fn from(index: count::Index) -> Self {
        Self::from_index(index.into_raw() as u8)
    }
}

impl Sealed for Shard {}
impl Sealed for Count {}

/// Compile-time local-CID auth carried by one mux.
/// Sealing prevents external fabrication of socket routing auth.
#[doc(hidden)]
pub trait LocalRoute: Sealed {
    type Native<'g>: Into<Source<'g>>;
    type Format: PeerRoute;

    fn format(&self) -> Self::Format;

    fn prefix(&self) -> Option<PrefixPlan> {
        None
    }

    #[doc(hidden)]
    fn spread(&self) -> Option<(Spread, (Count, Shard))> {
        None
    }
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

pub(crate) fn matches_peer(shard: Option<Shard>, cid: cid::Ref<'_>) -> bool {
    shard.is_none_or(|expected| Shard::from_bytes(cid.as_ref()) == Some(expected))
}

/// A local endpoint whose CIDs carry only the full entropy payload.
#[derive(Clone, Copy, Default, Eq, PartialEq)]
pub struct Plain;

impl Sealed for Plain {}

impl LocalRoute for Plain {
    type Native<'g> = net::SocketAddr;
    type Format = Self;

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
        matches_peer(Some(self), cid.as_ref_id())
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
    type Format = Plain;

    fn format(&self) -> Self::Format {
        Plain
    }

    fn prefix(&self) -> Option<PrefixPlan> {
        Some(PREFIX)
    }
}

#[doc(hidden)]
pub trait Placement: Sealed + Clone {
    #[doc(hidden)]
    fn spread(&self) -> Option<Spread> {
        None
    }
}

#[derive(Clone, Copy, Default, Eq, PartialEq)]
pub struct Direct;

impl Sealed for Direct {}
impl Placement for Direct {}

impl Placement for Spread {
    fn spread(&self) -> Option<Spread> {
        Some(self.clone())
    }
}

/// Local endpoint auth recovered only by consuming its affine binding.
pub struct Routed<P = Spread> {
    shard: Shard,
    count: Count,
    prefix: Option<PrefixPlan>,
    place: P,
}

impl<P> Sealed for Routed<P> {}

impl<P: Placement> LocalRoute for Routed<P> {
    type Native<'g> = datagram::Lease<'g>;
    type Format = Shard;

    fn format(&self) -> Self::Format {
        self.shard
    }

    fn prefix(&self) -> Option<PrefixPlan> {
        self.prefix
    }

    fn spread(&self) -> Option<(Spread, (Count, Shard))> {
        self.place
            .spread()
            .map(|spread| (spread, (self.count, self.shard)))
    }
}

/// One affine socket paired with the only QUIC shard that its selector admits.
pub struct Binding<'g, P = Spread> {
    socket: datagram::Lease<'g>,
    route: Routed<P>,
}

impl<P> Sealed for Binding<'_, P> {}

impl<P: Placement> Socket for Binding<'_, P> {
    type Route = Routed<P>;

    fn route(&self) -> &Routed<P> {
        &self.route
    }

    fn local_addr(&self) -> net::SocketAddr {
        self.socket.local_addr()
    }

    fn into_parts<'g>(self) -> Parts<'g, Routed<P>>
    where
        Self: 'g,
    {
        Parts(self.socket.shorten(), self.route)
    }
}

/// A completely installed QUIC routing group.
pub struct Group<P = Spread> {
    native: datagram::Group,
    count: Count,
    prefix: Option<PrefixPlan>,
    place: P,
}

impl<P: Placement> Group<P> {
    pub fn bind(addr: net::SocketAddr, count: Count, place: P) -> Result<Self, datagram::Error> {
        Self::install(addr, count, Plan::new(count.0, SELECTOR), place)
    }

    fn install(
        addr: net::SocketAddr,
        count: Count,
        plan: Plan,
        place: P,
    ) -> Result<Self, datagram::Error> {
        Ok(Self {
            native: datagram::Group::bind::<true>(addr, plan.with_boot(BOOTSTRAP))?,
            count,
            prefix: plan.prefix(),
            place,
        })
    }

    pub fn split(&mut self) -> impl ExactSizeIterator<Item = Binding<'_, P>> {
        let (count, prefix, place) = (self.count, self.prefix, &self.place);
        self.native.entries().map(move |(index, socket)| Binding {
            socket,
            route: Routed {
                shard: Shard::from(index),
                count,
                prefix,
                place: place.clone(),
            },
        })
    }
}

impl Group<Direct> {
    /// Admits both direct QUIC packets and packets carrying one return ticket.
    pub fn bind_relay(addr: net::SocketAddr, count: Count) -> Result<Self, datagram::Error> {
        let plan = Plan::new(count.0, SELECTOR).with_prefix(PREFIX);
        Self::install(addr, count, plan, Direct)
    }
}

const _: () = {
    assert!(CONNECTION_ID_LEN <= cid::Id::MAX_LEN);
    assert!(Ticket::LEN <= u8::MAX as usize);
    assert!(mem::size_of::<Count>() == mem::size_of::<u16>());
    assert!(mem::size_of::<Result<Count, count::Error>>() == 2 * mem::size_of::<u16>());
    assert!(mem::size_of::<Shard>() == 1);
    assert!(mem::size_of::<Plain>() == 0);
    assert!(mem::size_of::<SingleRoute>() == 0);
    assert!(!mem::needs_drop::<SingleRoute>());
    assert!(
        mem::size_of::<Routed<Direct>>() == mem::size_of::<(Shard, Count, Option<PrefixPlan>)>()
    );
    assert!(!mem::needs_drop::<Routed<Direct>>());
    assert!(
        mem::size_of::<Binding<'static, Direct>>()
            == mem::size_of::<(datagram::Lease<'static>, Shard, Count, Option<PrefixPlan>)>()
    );
};
