use std::{net, time};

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
use o3::{base::Either, mem::slot};

use crate::{
    Datagram, Frame, QueryPacket, config,
    lookup::error,
    net::entropy,
    query::family,
    storage::queries::{Finish, Index, Submission, index, ledger, state, stream, tx},
    wire::{Id, frames},
};

#[must_use = "a located DNS request remains pending until acquired"]
pub(in crate::storage::queries) struct Candidate<'ledger, 's, T, const N: usize> {
    pub(super) claim: ledger::Claim<'ledger>,
    pub(super) slots: &'ledger mut [ledger::Slot<'s, N>],
    pub(super) live: &'ledger mut stream::Live,
    pub(super) ids: &'ledger mut tx::Table<'s>,
    pub(super) now: time::Instant,
    pub(super) transport: T,
}

struct Ready<'a, 's> {
    request: &'a state::Request<'s>,
    phase: slot::Vacant<'a, tx::Lease<'s>, (), slot::Tagged>,
    ids: &'a mut tx::Table<'s>,
}

enum Outcome<T> {
    Commit(T),
    Defer(T),
    Fail(T, error::Kind),
}

impl<'ledger, 's, const N: usize> Candidate<'ledger, 's, (), N> {
    pub(in crate::storage::queries) fn start<'d, ID: Identity>(
        self,
        random: &mut entropy::Datagram<'_>,
        buffer: QueryPacket,
        sender: &mut socket::Sender<'d, ID, Datagram, send::Sourced>,
        sources: &[Source; config::MAX_SERVERS],
    ) -> Finish<Submission> {
        let branch = self.claim.branch();
        match branch.family() {
            family::Version::Four => {
                self.send::<net::Ipv4Addr, ID>(branch, random, buffer, sender, sources)
            }
            family::Version::Six => {
                self.send::<net::Ipv6Addr, ID>(branch, random, buffer, sender, sources)
            }
        }
    }

    fn send<'d, F: state::Select + 'ledger, ID: Identity>(
        self,
        branch: index::Branch,
        random: &mut entropy::Datagram<'_>,
        buffer: QueryPacket,
        sender: &mut socket::Sender<'d, ID, Datagram, send::Sourced>,
        sources: &[Source; config::MAX_SERVERS],
    ) -> Finish<Submission> {
        self.take::<F, _>(branch.lane(), Submission::Deferred, |ready| {
            let server = ready.request.server();
            let lease = match ready.ids.try_udp(branch, server, random) {
                Ok(lease) => lease,
                Err(cause) => {
                    return Outcome::Fail(Submission::Deferred, error::Kind::Identity(cause));
                }
            };
            let client = lease.client();
            let cookie = ready.ids.cookies(server);
            let id = Id::from_ordinal(lease.removed.index());
            let frame = frames::Builder::new(id, ready.request.name(), F::VERSION).udp(
                buffer,
                lease.epoch(),
                client,
                cookie,
            );
            let failure = match sender.queue(frame, *server.get(sources)) {
                Ok(()) => {
                    ready.phase.insert(lease.into());
                    return Outcome::Commit(Submission::Committed);
                }
                Err(rejected) => rejected.cause(),
            };
            ready.ids.release(lease.into());
            match failure {
                datagram::RejectCause::QueueFull | datagram::RejectCause::Resident { .. } => {
                    Outcome::Defer(Submission::Deferred)
                }
                cause @ (datagram::RejectCause::Inactive
                | datagram::RejectCause::IdentityExhausted
                | datagram::RejectCause::Submit(_)
                | datagram::RejectCause::Transfer(_)
                | datagram::RejectCause::BudgetMissing { .. }
                | datagram::RejectCause::Slot { .. }) => {
                    let cause = error::Kind::Datagram(error::Datagram::Rejected(cause));
                    Outcome::Fail(Submission::Failed(cause), cause)
                }
            }
        })
    }
}

impl<'ledger, 's, const N: usize> Candidate<'ledger, 's, Id, N> {
    pub(in crate::storage::queries) fn submit<'d, ID: Identity>(
        self,
        requests: &mut request::Requests<'_, '_, 'd, Frame, ID>,
        blocked: &mut bool,
    ) -> Finish<stream::Submission> {
        let branch = self.claim.branch();
        match branch.family() {
            family::Version::Four => self.send::<net::Ipv4Addr, ID>(branch, requests, blocked),
            family::Version::Six => self.send::<net::Ipv6Addr, ID>(branch, requests, blocked),
        }
    }

    fn send<'d, F: state::Select + 'ledger, ID: Identity>(
        self,
        branch: index::Branch,
        requests: &mut request::Requests<'_, '_, 'd, Frame, ID>,
        blocked: &mut bool,
    ) -> Finish<stream::Submission> {
        let id = self.transport;
        self.take::<F, _>(branch.lane(), stream::Submission::Deferred, |ready| {
            let lease = match ready.ids.try_tcp(branch, id) {
                Ok(lease) => lease,
                Err(cause) => {
                    return Outcome::Fail(
                        stream::Submission::Deferred,
                        error::Kind::Identity(cause),
                    );
                }
            };
            let value = frames::Builder::new(id, ready.request.name(), F::VERSION).tcp();
            let frame = match egress::NonEmpty::try_new(Frame::new(value, id)) {
                Ok(frame) => frame,
                Err(rejected) => {
                    let (frame, cause) = rejected.into_parts();
                    ready.ids.release_tcp(lease.cancel(frame));
                    return Outcome::Fail(stream::Submission::Rejected, error::Kind::Egress(cause));
                }
            };
            let frame = match requests.admit(frame) {
                Ok(request::Admission::Ready(output)) => {
                    output.push();
                    ready.phase.insert(lease.commit(tx::Commit::new(id)));
                    return Outcome::Commit(stream::Submission::Committed);
                }
                Ok(request::Admission::Rejected(rejected)) => {
                    let (frame, cause) = rejected.into_parts();
                    ready.ids.release_tcp(lease.cancel(frame.into_inner()));
                    return Outcome::Fail(
                        stream::Submission::Rejected,
                        error::Kind::Close {
                            reason: close::Reason::Egress(cause),
                        },
                    );
                }
                Err(frame) => frame,
                Ok(request::Admission::Saturated(frame)) => {
                    *blocked = true;
                    frame
                }
            };
            ready.ids.release_tcp(lease.cancel(frame.into_inner()));
            Outcome::Defer(stream::Submission::Deferred)
        })
    }
}

impl<'ledger, 's, T, const N: usize> Candidate<'ledger, 's, T, N> {
    fn take<F: state::Select + 'ledger, V>(
        self,
        lane: Index,
        deferred: V,
        start: impl FnOnce(Ready<'_, 's>) -> Outcome<V>,
    ) -> Finish<V> {
        let Self {
            claim,
            slots,
            live,
            ids,
            now,
            ..
        } = self;
        let Some(Either::Right(query)) = slots.get_mut(usize::from(lane.raw())) else {
            claim.commit();
            return Finish::Done(deferred);
        };
        let row = F::row(query);
        let state::Branch::Active(request) = &mut row.value else {
            claim.commit();
            return Finish::Done(deferred);
        };
        let Some(phase) = row.transaction.vacant() else {
            claim.commit();
            return Finish::Done(deferred);
        };
        if request.deadline <= now {
            return Finish::Done(deferred);
        }
        match start(Ready {
            request,
            phase,
            ids,
        }) {
            Outcome::Commit(value) => {
                claim.commit();
                Finish::Done(value)
            }
            Outcome::Defer(value) => Finish::Done(value),
            Outcome::Fail(value, cause) => {
                request.release(live);
                row.value = state::Branch::Failed(cause);
                claim.commit();
                Finish::Complete { value, lane }
            }
        }
    }
}
