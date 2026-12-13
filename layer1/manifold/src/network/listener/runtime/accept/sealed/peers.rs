use crate::network::{Physical, listener::runtime::accept::Admission};
use dope_core::driver::route::{Identity, KeyTag, table::conn::Capacity};
use dope_runtime::random;
use o3::{
    alloc,
    base::cell::region,
    depot::{
        capacity,
        map::{
            self,
            keyed::{self, linked},
        },
    },
};
use std::{hash::BuildHasher as _, mem, net, num};

pub struct Full;

pub enum Absent {}

pub trait Book<'d, ID: Identity> {
    fn release(&mut self, admit: Admission<'d, ID>);
}

type Table<B> = linked::Table<keyed::Slab<Peer, (), 1, true>, Box<[Option<linked::Link>]>, B>;

pub struct Peers<'d, ID: Identity> {
    limit: num::NonZero<u32>,
    table: Table<crate::Lane<'d, ID>>,
    hash: random::HashState<'d>,
}

impl<'d, ID: Identity> Peers<'d, ID> {
    pub(in crate::network::listener::runtime::accept) fn try_new(
        capacity: Capacity,
        limit: num::NonZero<u32>,
        hash: random::HashState<'d>,
        lane: region::Token<crate::Lane<'d, ID>>,
    ) -> Result<Self, alloc::Error> {
        Ok(Self {
            limit,
            table: linked::Table::try_new(map::Plan::from_bounded(capacity.bounded()))?.brand(lane),
            hash,
        })
    }

    pub(in crate::network::listener::runtime::accept) fn acquire(
        &mut self,
        ip: net::IpAddr,
    ) -> Result<Admission<'d, ID>, Full> {
        let key = ByIp {
            hash: self.hash.hash_one(ip),
            ip,
        };
        match self.table.entry(key) {
            Ok(map::Entry::Occupied(mut row)) => row.seat(self.limit).map(Admission).ok_or(Full),
            Ok(map::Entry::Vacant(row)) => Ok(Admission(row.seat(()))),
            Err(capacity::Full) => Err(Full),
        }
    }
}

impl<'d, ID: Identity> Book<'d, ID> for Absent {
    fn release(&mut self, _: Admission<'d, ID>) {
        match *self {}
    }
}

impl<'d, ID: Identity> Book<'d, ID> for Peers<'d, ID> {
    fn release(&mut self, admit: Admission<'d, ID>) {
        self.table.leave(admit.0);
    }
}

const _: () = assert!(
    mem::size_of::<Option<Admission<'static, KeyTag<0>>>>()
        == mem::size_of::<Physical<'static, KeyTag<0>>>()
);

struct Peer {
    hash: u64,
    ip: net::IpAddr,
}

impl keyed::Cell for Peer {
    fn home(&self) -> u64 {
        self.hash
    }
}

#[derive(Clone, Copy)]
struct ByIp {
    hash: u64,
    ip: net::IpAddr,
}

impl keyed::Probe<Peer> for ByIp {
    fn hash(self) -> u64 {
        self.hash
    }

    fn same(self, item: &Peer) -> Option<&Peer> {
        (item.ip == self.ip).then_some(item)
    }
}

impl keyed::Key<Peer> for ByIp {
    type Rest = ();

    fn make(self, (): ()) -> Peer {
        Peer {
            hash: self.hash,
            ip: self.ip,
        }
    }
}
