use std::{net, pin, time};

use dope::{
    core::{driver::route::Identity, io::datagram::source::Source},
    manifold::{
        client::{app::request, close},
        network::{
            conn::egress,
            datagram::{self, send, socket},
        },
    },
};
use o3::{base::Either, buffer::pool};

use crate::{
    config,
    lookup::error,
    net::entropy,
    query::family,
    storage::queries::{Finish, Index, Submission, index, ledger, state, stream, tx},
    wire::{Id, frames},
};

#[must_use = "a located DNS request remains pending until acquired"]
pub(in crate::storage::queries) struct Udp<'ledger, 's, const N: usize> {
    inner: Candidate<'ledger, 's, N>,
}

#[must_use = "a located DNS request remains pending until acquired"]
pub(in crate::storage::queries) struct Tcp<'ledger, 's, const N: usize> {
    inner: Candidate<'ledger, 's, N>,
    id: Id,
}

struct Candidate<'ledger, 's, const N: usize> {
    claim: ledger::Claim<'ledger, 's>,
    slots: &'ledger mut [ledger::Slot<'s, N>],
    live: &'ledger mut stream::Live,
    ids: &'ledger mut tx::Table<'s>,
    now: time::Instant,
}

struct Ready<'ledger, 's, F, const N: usize> {
    claim: ledger::Claim<'ledger, 's>,
    active: state::Active<'ledger, 's, F, N>,
    live: &'ledger mut stream::Live,
    ids: &'ledger mut tx::Table<'s>,
    lane: Index,
}

impl<'ledger, 's, const N: usize> Udp<'ledger, 's, N> {
    pub(super) fn new(
        claim: ledger::Claim<'ledger, 's>,
        slots: &'ledger mut [ledger::Slot<'s, N>],
        live: &'ledger mut stream::Live,
        ids: &'ledger mut tx::Table<'s>,
        now: time::Instant,
    ) -> Self {
        Self {
            inner: Candidate::new(claim, slots, live, ids, now),
        }
    }

    pub(in crate::storage::queries) fn start<'d, ID: Identity>(
        self,
        random: &mut entropy::Datagram<'_>,
        buffer: pool::Cursor<pool::Width<{ frames::MAX_QUERY_BYTES }>>,
        socket: pin::Pin<&mut socket::raw::State<'d, ID, frames::Datagram, send::Sourced>>,
        sources: &[Source; config::MAX_SERVERS],
    ) -> Finish<Submission> {
        match self.inner.family() {
            family::Version::Four => {
                self.send::<net::Ipv4Addr, ID>(random, buffer, socket, sources)
            }
            family::Version::Six => self.send::<net::Ipv6Addr, ID>(random, buffer, socket, sources),
        }
    }

    fn send<'d, F: state::Select + 'ledger, ID: Identity>(
        self,
        random: &mut entropy::Datagram<'_>,
        buffer: pool::Cursor<pool::Width<{ frames::MAX_QUERY_BYTES }>>,
        mut socket: pin::Pin<&mut socket::raw::State<'d, ID, frames::Datagram, send::Sourced>>,
        sources: &[Source; config::MAX_SERVERS],
    ) -> Finish<Submission> {
        let Some(ready) = self.inner.take::<F>() else {
            return Finish::Done(Submission::Deferred);
        };
        let branch = index::Branch::new(ready.lane, F::VERSION);
        let req = &*ready.active.request;
        let server = req.server();
        let name = req.name();
        let lease = match ready.ids.try_udp(branch, server, random) {
            Ok(lease) => lease,
            Err(cause) => {
                let lane = ready.fail(error::Kind::Identity(cause));
                return Finish::Complete {
                    value: Submission::Deferred,
                    lane,
                };
            }
        };
        let client = lease.client();
        let cookie = ready.ids.cookies(server);
        let id = Id::from_ordinal(lease.removed.index());
        let datagram =
            frames::Builder::new(id, name, F::VERSION).udp(buffer, lease.epoch(), client, cookie);
        let status = match socket.as_mut().queue(datagram, *server.get(sources)) {
            Ok(()) => Submission::Committed,
            Err(rejected) => match rejected.cause() {
                datagram::RejectCause::QueueFull | datagram::RejectCause::Resident { .. } => {
                    Submission::Deferred
                }
                cause @ (datagram::RejectCause::Inactive
                | datagram::RejectCause::IdentityExhausted
                | datagram::RejectCause::Submit(_)
                | datagram::RejectCause::Transfer(_)
                | datagram::RejectCause::BudgetMissing { .. }
                | datagram::RejectCause::Slot { .. }) => {
                    Submission::Failed(error::Kind::Datagram(error::Datagram::Rejected(cause)))
                }
            },
        };
        match status {
            Submission::Committed => {
                ready.commit(lease.into());
                Finish::Done(status)
            }
            Submission::Deferred => {
                ready.rollback(lease);
                Finish::Done(status)
            }
            Submission::Failed(cause) => {
                ready.ids.release(lease.into());
                Finish::Complete {
                    value: status,
                    lane: ready.fail(cause),
                }
            }
        }
    }
}

impl<'ledger, 's, const N: usize> Tcp<'ledger, 's, N> {
    pub(super) fn new(
        claim: ledger::Claim<'ledger, 's>,
        slots: &'ledger mut [ledger::Slot<'s, N>],
        live: &'ledger mut stream::Live,
        ids: &'ledger mut tx::Table<'s>,
        now: time::Instant,
        id: Id,
    ) -> Self {
        Self {
            inner: Candidate::new(claim, slots, live, ids, now),
            id,
        }
    }

    pub(in crate::storage::queries) fn submit<'d, ID: Identity>(
        self,
        requests: &mut request::Requests<'_, '_, 'd, stream::Frame, ID>,
        blocked: &mut bool,
    ) -> Finish<stream::Submission> {
        match self.inner.family() {
            family::Version::Four => self.send::<net::Ipv4Addr, ID>(requests, blocked),
            family::Version::Six => self.send::<net::Ipv6Addr, ID>(requests, blocked),
        }
    }

    fn send<'d, F: state::Select + 'ledger, ID: Identity>(
        self,
        requests: &mut request::Requests<'_, '_, 'd, stream::Frame, ID>,
        blocked: &mut bool,
    ) -> Finish<stream::Submission> {
        let Some(ready) = self.inner.take::<F>() else {
            return Finish::Done(stream::Submission::Deferred);
        };
        let branch = index::Branch::new(ready.lane, F::VERSION);
        let lease = match ready.ids.try_tcp(branch, self.id) {
            Ok(lease) => lease,
            Err(cause) => {
                return Finish::Complete {
                    value: stream::Submission::Deferred,
                    lane: ready.fail(error::Kind::Identity(cause)),
                };
            }
        };
        let req = &*ready.active.request;
        let value = frames::Builder::new(self.id, req.name(), F::VERSION).tcp();
        let frame = match egress::NonEmpty::try_new(stream::Frame::new(value, self.id)) {
            Ok(frame) => frame,
            Err(rejected) => {
                let (frame, cause) = rejected.into_parts();
                return Finish::Complete {
                    value: stream::Submission::Rejected,
                    lane: ready.reject(lease.cancel(frame), error::Kind::Egress(cause)),
                };
            }
        };
        let frame = match requests.admit(frame) {
            Ok(request::Admission::Ready(output)) => {
                output.push();
                ready.commit(lease.commit(tx::Commit::new(self.id)));
                return Finish::Done(stream::Submission::Committed);
            }
            Ok(request::Admission::Rejected(rejected)) => {
                let (frame, cause) = rejected.into_parts();
                return Finish::Complete {
                    value: stream::Submission::Rejected,
                    lane: ready.reject(
                        lease.cancel(frame.into_inner()),
                        error::Kind::Close {
                            reason: close::Reason::Egress(cause),
                        },
                    ),
                };
            }
            Err(frame) => frame,
            Ok(request::Admission::Saturated(frame)) => {
                *blocked = true;
                frame
            }
        };
        ready.defer(lease.cancel(frame.into_inner()));
        Finish::Done(stream::Submission::Deferred)
    }
}

impl<'ledger, 's, const N: usize> Candidate<'ledger, 's, N> {
    fn new(
        claim: ledger::Claim<'ledger, 's>,
        slots: &'ledger mut [ledger::Slot<'s, N>],
        live: &'ledger mut stream::Live,
        ids: &'ledger mut tx::Table<'s>,
        now: time::Instant,
    ) -> Self {
        Self {
            claim,
            slots,
            live,
            ids,
            now,
        }
    }

    fn family(&self) -> family::Version {
        index::Branch::from_ordinal(self.claim.index()).family()
    }

    fn take<F: state::Select + 'ledger>(self) -> Option<Ready<'ledger, 's, F, N>> {
        let Self {
            claim,
            slots,
            live,
            ids,
            now,
        } = self;
        let lane = index::Branch::from_ordinal(claim.index()).lane();
        let Some(Either::Right(query)) = slots.get_mut(usize::from(lane.raw())) else {
            claim.commit();
            return None;
        };
        let Some(active) = state::Active::pending(F::row(query)) else {
            claim.commit();
            return None;
        };
        if active.request.deadline <= now {
            return None;
        }
        Some(Ready {
            claim,
            active,
            live,
            ids,
            lane,
        })
    }
}

impl<'s, F, const N: usize> Ready<'_, 's, F, N> {
    fn commit(self, lease: tx::Lease<'s>) {
        self.active.bind(lease);
        self.claim.commit();
    }

    fn fail(self, cause: error::Kind) -> Index {
        self.active.finish(self.live, state::Branch::Failed(cause));
        self.claim.commit();
        self.lane
    }

    fn reject(self, cancel: tx::Occupied, cause: error::Kind) -> Index {
        self.ids.release_tcp(cancel);
        self.fail(cause)
    }

    fn defer(self, cancel: tx::Occupied) {
        self.ids.release_tcp(cancel);
    }

    fn rollback(self, lease: tx::Udp<'s>) {
        self.ids.release(lease.into());
    }
}
