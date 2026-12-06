use crate::{
    app::creation,
    network::{conn::pool, listener::runtime::accept::Admission},
};
use dope_core::driver::route::{Identity, KeyTag, table::Capacity};
use dope_runtime::random;
use o3::{
    alloc::BoxSliceExt as _,
    depot::{self, map},
};
use std::{hash::BuildHasher as _, marker, mem, net, num};

pub(in crate::network::listener::runtime::accept) struct Full;

pub(in crate::network::listener::runtime::accept) struct Peers<'d, ID: Identity> {
    limit: num::NonZero<u32>,
    table: map::raw::Flat<Peer>,
    peers: Box<[mem::MaybeUninit<net::IpAddr>]>,
    hash: random::HashState<'d>,
    owner: marker::PhantomData<fn(pool::Key<'d, ID>) -> pool::Key<'d, ID>>,
}

impl<'d, ID: Identity> Peers<'d, ID> {
    pub(in crate::network::listener::runtime::accept) fn try_new(
        capacity: Capacity,
        limit: num::NonZero<u32>,
        hash: random::HashState<'d>,
    ) -> Result<Self, creation::Error> {
        let plan = map::Plan::new(capacity.count().get()).map_err(|cause| {
            creation::Error::Config(crate::ConfigError::ListenerPeerCapacity(cause))
        })?;
        let table = map::raw::Flat::try_new(plan).map_err(creation::Error::Allocation)?;
        Ok(Self {
            limit,
            table,
            peers: Box::try_uninit(capacity.count().get()).map_err(creation::Error::Allocation)?,
            hash,
            owner: marker::PhantomData,
        })
    }

    pub(in crate::network::listener::runtime::accept) fn release(
        &mut self,
        admit: Admission<'d, ID>,
    ) {
        use depot::raw::Compact as _;

        // SAFETY: this affine admission owns the initialized lane until release.
        let ip = unsafe {
            self.peers
                .get_unchecked(admit.0.into_raw() as usize)
                .assume_init_read()
        };
        let hash = self.hash.hash_one(ip);
        // SAFETY: each admission holds a count in this table for this IP, and
        // its immutable hash state reproduces the insertion hash until release.
        let found = unsafe {
            depot::raw::Proof::new((&mut self.table, admit, hash, |peer: &Peer| peer.ip == ip))
        };
        let (mut entry, _) = found.member();
        match num::NonZero::new(entry.get().connections.get() - 1) {
            Some(count) => entry.get_mut().connections = count,
            None => entry.discard(),
        }
    }

    pub(in crate::network::listener::runtime::accept) fn acquire(
        &mut self,
        key: pool::Key<'d, ID>,
        ip: net::IpAddr,
    ) -> Result<Admission<'d, ID>, Full> {
        use depot::raw::Compact as _;
        use map::Entry;

        let hash = self.hash.hash_one(ip);
        let Some(entry) = self.table.try_entry(hash, |peer| peer.ip == ip) else {
            return Err(Full);
        };
        match entry {
            Entry::Occupied(mut entry) => {
                let peer = entry.get_mut();
                if peer.connections >= self.limit {
                    return Err(Full);
                }
                peer.connections = peer.connections.saturating_add(1);
            }
            Entry::Vacant(entry) => {
                entry.insert(Peer {
                    ip,
                    connections: num::NonZero::<u32>::MIN,
                });
            }
        }
        let key = pool::Physical::bind(key);
        // SAFETY: this pool reservation and the peer lanes share the prepared capacity.
        unsafe { self.peers.get_unchecked_mut(key.into_raw() as usize) }.write(ip);
        Ok(Admission(key))
    }
}

const _: () = assert!(
    mem::size_of::<Option<Admission<'static, KeyTag<0>>>>()
        == mem::size_of::<pool::Physical<'static, KeyTag<0>>>()
);

struct Peer {
    ip: net::IpAddr,
    connections: num::NonZero<u32>,
}
