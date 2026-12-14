use std::{mem, ops::ControlFlow};

use dope::{
    core::{driver::route::Identity, io::datagram::source::Source},
    manifold::network::datagram::{self, send, socket},
};
use o3::{alloc, depot::index::set};

use crate::{
    Datagram, QueryPacket, config,
    lookup::error,
    net::entropy,
    storage::queries::{
        index,
        ledger::starts::{Outcome, Ready, Transport},
        state,
        tx::{self, Removed, cookies, lease},
    },
    wire::{Id, frames},
};

pub(in crate::storage::queries) struct Queue<'a, 'd, ID: Identity> {
    pub(in crate::storage::queries) random: &'a entropy::Datagram<'d>,
    pub(in crate::storage::queries) buffer: QueryPacket,
    pub(in crate::storage::queries) sender: &'a mut socket::Sender<'d, ID, Datagram, send::Sourced>,
    pub(in crate::storage::queries) sources: &'a [Source; config::MAX_SERVERS],
}

impl<ID: Identity> Transport for Queue<'_, '_, ID> {
    fn send<F: state::Select>(self, branch: index::Branch, ready: Ready<'_, '_>) -> Outcome {
        let ids = ready.ids;
        let server = ready.request.server();
        let removed = match ids.take_udp(self.random.start(ids.cursor)) {
            Ok(removed) => removed,
            Err(cause) => {
                return Outcome::Fail(error::Kind::Identity(cause), ControlFlow::Break(()));
            }
        };
        let (cookie, cached) = match ids.cookies.issue(server, self.random) {
            Ok(pair) => pair,
            Err(cause) => {
                removed.restore();
                return Outcome::Fail(error::Kind::Identity(cause), ControlFlow::Break(()));
            }
        };
        ids.cursor = ids.cursor.wrapping_add(1);
        let index = removed.index();
        ids.owners[usize::from(index.raw())] = Some(branch);
        let id = Id::from_ordinal(index);
        let lease = tx::Lease::Udp(lease::Udp::new(removed, ids.epoch, cookie));
        let frame = frames::Builder::new(id, ready.request.name(), F::VERSION).udp(
            self.buffer,
            ids.epoch,
            cookie.client(),
            cached,
        );
        let cause = match self.sender.queue(frame, *server.get(self.sources)) {
            Ok(()) => {
                ready.phase.insert(lease);
                return Outcome::Commit;
            }
            Err(rejected) => rejected.cause(),
        };
        ids.release(lease);
        match cause {
            datagram::RejectCause::QueueFull | datagram::RejectCause::Resident { .. } => {
                Outcome::Defer
            }
            cause @ (datagram::RejectCause::Inactive
            | datagram::RejectCause::IdentityExhausted
            | datagram::RejectCause::Submit(_)
            | datagram::RejectCause::Transfer(_)
            | datagram::RejectCause::BudgetMissing { .. }
            | datagram::RejectCause::Slot { .. }) => Outcome::Fail(
                error::Kind::Datagram(error::Datagram::Rejected(cause)),
                ControlFlow::Break(()),
            ),
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
#[repr(transparent)]
pub(crate) struct Epoch(u64);

pub(in crate::storage::queries) struct Table<'s> {
    pool: &'s set::State<Id, u16, 2, set::Disjoint>,
    epochs: [set::Id<2>; 2],
    owners: Box<[Option<index::Branch>; Id::CAPACITY * 2]>,
    streams: u32,
    cursor: u64,
    epoch: Epoch,
    pub(in crate::storage::queries) cookies: cookies::Cookies,
}

impl<'s> Table<'s> {
    pub(in crate::storage::queries) fn try_new(
        pool: &'s set::State<Id, u16, 2, set::Disjoint>,
    ) -> Result<Self, alloc::Error> {
        let owners = alloc::Global.try_filled(None)?;
        Ok(Self {
            pool,
            epochs: [set::Id::at::<0>(), set::Id::at::<1>()],
            owners,
            streams: 0,
            cursor: 0,
            epoch: Epoch::ZERO,
            cookies: cookies::Cookies::new(),
        })
    }

    pub(in crate::storage::queries) fn bind_udp(&mut self) {
        self.cookies.clear();
    }

    /// Restores a refused identity lease before reporting the allocation failure.
    fn take_udp(&mut self, start: Id) -> Result<Removed<'s>, error::Identity> {
        let removed = match self.pool.take_from(self.epochs[0], start.ordinal()) {
            Some(removed) => removed,
            None => {
                let removed = self.pool.take_from(self.epochs[1], start.ordinal()).ok_or(
                    error::Identity::Datagram {
                        capacity: Id::CAPACITY,
                    },
                )?;
                if let Err(error) = self.try_rotate() {
                    removed.restore();
                    return Err(error);
                }
                removed
            }
        };
        Ok(removed)
    }

    pub(in crate::storage::queries) fn try_tcp(
        &mut self,
        owner: index::Branch,
        id: Id,
    ) -> Result<lease::Tcp, error::Identity> {
        let slot = &mut self.owners[Id::CAPACITY + usize::from(id.wire())];
        if slot.is_some() {
            return Err(error::Identity::Stream { id: id.wire() });
        }
        *slot = Some(owner);
        self.streams += 1;
        Ok(lease::Tcp::new())
    }

    pub(in crate::storage::queries) fn release(&mut self, lease: tx::Lease<'s>) {
        match lease {
            tx::Lease::Tcp(id) => self.release_tcp(id),
            tx::Lease::Udp(lease) => {
                self.owners[usize::from(lease.removed.index().raw())] = None;
                let free = if lease.epoch() == self.epoch {
                    self.epochs[1]
                } else {
                    self.epochs[0]
                };
                lease.removed.insert(free);
            }
        }
    }

    pub(in crate::storage::queries) fn udp_owner(&self, id: Id) -> Option<index::Branch> {
        self.owners[usize::from(id.wire())]
    }

    pub(in crate::storage::queries) fn stream_owner(&self, id: Id) -> Option<index::Branch> {
        self.owners[Id::CAPACITY + usize::from(id.wire())]
    }

    pub(in crate::storage::queries) const fn has_stream(&self) -> bool {
        self.streams != 0
    }

    pub(in crate::storage::queries) fn release_tcp(&mut self, id: tx::Occupied) {
        if self.owners[Id::CAPACITY + usize::from(id.id().wire())]
            .take()
            .is_some()
        {
            self.streams -= 1;
        }
    }

    fn try_rotate(&mut self) -> Result<(), error::Identity> {
        let next = self.epoch.try_next()?;
        self.epoch = next;
        self.cookies.clear();
        self.epochs.swap(0, 1);
        Ok(())
    }
}

impl Epoch {
    const MAX: u64 = u64::MAX / config::MAX_SERVERS as u64;
    const OFFSETS: [u64; config::MAX_SERVERS] = [0, 1, 2, 3];
    pub(in crate::storage::queries::tx) const ZERO: Self = Self(0);

    pub(in crate::storage::queries::tx) fn cookie(self, server: crate::ServerIndex) -> u64 {
        self.0 * config::MAX_SERVERS as u64 + server.get(&Self::OFFSETS)
    }

    pub(in crate::storage::queries::tx) fn try_next(self) -> Result<Self, error::Identity> {
        let next = self.0 + 1;
        if next > Self::MAX {
            return Err(error::Identity::Cookie {
                epoch: next,
                servers: config::MAX_SERVERS,
            });
        }
        Ok(Self(next))
    }
}

const _: () = {
    assert!(mem::size_of::<Result<(), error::Identity>>() == 24);
    assert!(mem::size_of::<lease::Udp<'static>>() == 40);
    assert!(
        mem::size_of::<Result<lease::Udp<'static>, error::Identity>>()
            == mem::size_of::<lease::Udp<'static>>()
    );
    assert!(mem::size_of::<Epoch>() == mem::size_of::<u64>());
    assert!(Id::CAPACITY < u32::MAX as usize);
};
