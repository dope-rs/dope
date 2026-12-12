use std::{convert::Infallible, net::IpAddr};

use dope_core::{
    dope_sys::io::socket::addr,
    driver::route::{Identity, table::conn::Capacity},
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
            sealed::peers::{Absent, Book, Full, Peers},
        },
    },
};

pub struct Plain;
pub struct Addressed;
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
    type Peer;
    type Invalid;
    type Select: Copy;
    type Book<'d, ID: Identity>: Book<'d, ID>;
    type Fixed<'d, ID: Identity>: accept::raw::Complete<'d, ID, Self::Peer, Self::Invalid, Select = Self::Select>;
    type Scratch: accept::raw::Scratch<Self::Select, Self::Peer, Self::Invalid>;

    fn invalid(cause: Self::Invalid) -> addr::Error;

    fn admit<'p, 'd, ID: Identity>(
        quota: &mut Option<Self::Book<'d, ID>>,
        peer: &'p Self::Peer,
    ) -> Result<Admitted<'p, 'd, ID, Self>, Full>;
}

impl Capture for Plain {
    type Demand = ();
    type Peer = ();
    type Invalid = Infallible;
    type Select = ();
    type Book<'d, ID: Identity> = Absent;
    type Fixed<'d, ID: Identity> = Multi<'d, ID>;
    type Scratch = accept::raw::NoPeer;

    fn invalid(cause: Infallible) -> addr::Error {
        match cause {}
    }

    fn admit<'p, 'd, ID: Identity>(
        quota: &mut Option<Self::Book<'d, ID>>,
        (): &'p (),
    ) -> Result<Admitted<'p, 'd, ID, Self>, Full> {
        match quota {
            Some(book) => match *book {},
            None => Ok((None, ())),
        }
    }
}

impl Capture for Addressed {
    type Demand = IpAddr;
    type Peer = IpAddr;
    type Invalid = addr::Error;
    type Select = ();
    type Book<'d, ID: Identity> = Peers<'d, ID>;
    type Fixed<'d, ID: Identity> = Lanes<'d, ID>;
    type Scratch = accept::raw::ReadIp;

    fn invalid(cause: addr::Error) -> addr::Error {
        cause
    }

    fn admit<'p, 'd, ID: Identity>(
        quota: &mut Option<Self::Book<'d, ID>>,
        peer: &'p IpAddr,
    ) -> Result<Admitted<'p, 'd, ID, Self>, Full> {
        let admit = match quota {
            Some(peers) => Some(peers.acquire(*peer)?),
            None => None,
        };
        Ok((admit, peer))
    }
}

impl Capture for Dynamic {
    type Demand = ();
    type Peer = Option<IpAddr>;
    type Invalid = addr::Error;
    type Select = bool;
    type Book<'d, ID: Identity> = Peers<'d, ID>;
    type Fixed<'d, ID: Identity> = Mode<'d, ID>;
    type Scratch = accept::raw::Chosen;

    fn invalid(cause: addr::Error) -> addr::Error {
        cause
    }

    fn admit<'p, 'd, ID: Identity>(
        quota: &mut Option<Self::Book<'d, ID>>,
        peer: &'p Option<IpAddr>,
    ) -> Result<Admitted<'p, 'd, ID, Self>, Full> {
        match (peer, quota) {
            (Some(ip), Some(peers)) => Ok((Some(peers.acquire(*ip)?), ())),
            (Some(_), None) | (None, Some(_)) | (None, None) => Ok((None, ())),
        }
    }
}
