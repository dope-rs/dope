use std::{convert::Infallible, net};

use dope_core::{
    Backend,
    dope_sys::io::socket::addr,
    driver::route::{Identity, table::conn::Capacity},
    io::socket,
};
use dope_runtime::random;
use o3::{alloc, base::cell::region};

use crate::{
    app::env::quota::PerIp,
    network::listener::{
        handler,
        runtime::accept::{
            self, Admission,
            mode::{Lanes, Mode, Multi},
            sealed::{
                Invalid,
                peers::{Absent, Book, Full, Peers},
            },
        },
    },
};

pub struct Plain;
pub struct Addressed;
pub struct Local;
pub struct Dynamic;

type Admitted<'p, 'd, ID, C> = (
    Option<Admission<'d, ID>>,
    <<C as Capture>::Demand as handler::Demand>::Input<'p>,
);

pub struct Limits<'d, ID: Identity> {
    pub(in crate::network::listener) capture: bool,
    pub(in crate::network::listener) peers: Option<Peers<'d, ID>>,
}

impl<'d, ID: Identity> Limits<'d, ID> {
    pub(crate) fn try_new(
        policy: PerIp,
        capacity: Capacity,
        hash: random::HashState<'d>,
        lane: region::Token<crate::Lane<'d, ID>>,
    ) -> Result<Self, alloc::Error> {
        let limit = policy.limit();
        Ok(Self {
            capture: limit.is_some(),
            peers: match limit {
                Some(limit) if limit < capacity.count() => {
                    Some(Peers::try_new(capacity, limit, hash, lane)?)
                }
                Some(_) | None => None,
            },
        })
    }
}

pub trait Capture: Sized {
    type Demand: handler::Demand;
    type Peer<'p>: Copy;
    type Invalid: Invalid;
    type Select: Copy;
    type Output<'d>: Copy + 'd;
    type Book<'d, ID: Identity>: Book<'d, ID>;
    type Fixed<'d, ID: Identity>: accept::Complete<'d, ID, Self, Select = Self::Select>;
    type Scratch: for<'p> accept::Scratch<'p, Select = Self::Select>;

    fn decode<'p, F>(
        fd: F,
        address: <Self::Scratch as accept::Scratch<'p>>::View,
    ) -> (F, Result<Self::Peer<'p>, Self::Invalid>);

    fn admit<'p, 'a: 'p, 'd, ID: Identity>(
        quota: &mut Option<Self::Book<'d, ID>>,
        peer: &'p Self::Peer<'a>,
    ) -> Result<Admitted<'p, 'd, ID, Self>, Full>;
}

impl Capture for Plain {
    type Demand = ();
    type Peer<'p> = ();
    type Invalid = Infallible;
    type Select = ();
    type Book<'d, ID: Identity> = Absent;
    type Fixed<'d, ID: Identity> = Multi<'d, ID>;
    type Output<'d> = ();
    type Scratch = accept::NoPeer;

    fn decode<'p, F>(
        fd: F,
        _: <Self::Scratch as accept::Scratch<'p>>::View,
    ) -> (F, Result<Self::Peer<'p>, Self::Invalid>) {
        (fd, Ok(()))
    }

    fn admit<'p, 'a: 'p, 'd, ID: Identity>(
        quota: &mut Option<Self::Book<'d, ID>>,
        (): &'p (),
    ) -> Result<Admitted<'p, 'd, ID, Self>, Full> {
        match quota {
            Some(book) => match *book {},
            None => Ok((None, ())),
        }
    }
}

impl Capture for Local {
    type Demand = socket::Unix;
    type Peer<'p> = addr::Peer<'p>;
    type Invalid = addr::Error;
    type Select = ();
    type Book<'d, ID: Identity> = Absent;
    type Fixed<'d, ID: Identity> = Lanes<'d, ID>;
    type Output<'d> = addr::Storage;
    type Scratch = addr::Storage;

    fn decode<'p, F>(
        fd: F,
        address: <Self::Scratch as accept::Scratch<'p>>::View,
    ) -> (F, Result<Self::Peer<'p>, Self::Invalid>) {
        (fd, address.unix::<Backend>())
    }

    fn admit<'p, 'a: 'p, 'd, ID: Identity>(
        _: &mut Option<Absent>,
        peer: &'p addr::Peer<'a>,
    ) -> Result<Admitted<'p, 'd, ID, Self>, Full> {
        Ok((None, *peer))
    }
}

impl Capture for Addressed {
    type Demand = net::SocketAddr;
    type Peer<'p> = net::SocketAddr;
    type Invalid = addr::Error;
    type Select = ();
    type Book<'d, ID: Identity> = Peers<'d, ID>;
    type Fixed<'d, ID: Identity> = Lanes<'d, ID>;
    type Output<'d> = addr::Storage;
    type Scratch = addr::Storage;

    fn decode<'p, F>(
        fd: F,
        address: <Self::Scratch as accept::Scratch<'p>>::View,
    ) -> (F, Result<Self::Peer<'p>, Self::Invalid>) {
        (fd, address.to_std())
    }

    fn admit<'p, 'a: 'p, 'd, ID: Identity>(
        quota: &mut Option<Self::Book<'d, ID>>,
        peer: &'p net::SocketAddr,
    ) -> Result<Admitted<'p, 'd, ID, Self>, Full> {
        let admit = match quota {
            Some(peers) => Some(peers.acquire(peer.ip())?),
            None => None,
        };
        Ok((admit, peer))
    }
}

impl Capture for Dynamic {
    type Demand = ();
    type Peer<'p> = Option<net::IpAddr>;
    type Invalid = addr::Error;
    type Select = bool;
    type Book<'d, ID: Identity> = Peers<'d, ID>;
    type Fixed<'d, ID: Identity> = Mode<'d, ID>;
    type Output<'d> = addr::Storage;
    type Scratch = Option<addr::Storage>;

    fn decode<'p, F>(
        fd: F,
        address: <Self::Scratch as accept::Scratch<'p>>::View,
    ) -> (F, Result<Self::Peer<'p>, Self::Invalid>) {
        let peer = match address {
            Some(address) => address.to_std().map(|peer| Some(peer.ip())),
            None => Ok(None),
        };
        (fd, peer)
    }

    fn admit<'p, 'a: 'p, 'd, ID: Identity>(
        quota: &mut Option<Self::Book<'d, ID>>,
        peer: &'p Option<net::IpAddr>,
    ) -> Result<Admitted<'p, 'd, ID, Self>, Full> {
        match (peer, quota) {
            (Some(ip), Some(peers)) => Ok((Some(peers.acquire(*ip)?), ())),
            (Some(_), None) | (None, Some(_)) | (None, None) => Ok((None, ())),
        }
    }
}
