use std::{net, ops::ControlFlow, time};

use dope::{
    core::driver::route::Identity,
    manifold::{
        client::{app::request, close},
        network::conn::egress,
    },
};
use o3::{base::Either, mem::slot};

use crate::{
    Frame,
    lookup::error,
    query::family,
    storage::queries::{index, ledger, ledger::slot::complete, state, stream, tx},
    wire::{Id, frames},
};

#[must_use = "a located DNS request remains pending until acquired"]
pub(in crate::storage::queries) struct Candidate<'ledger, 's, const N: usize> {
    pub(super) claim: ledger::Claim<'ledger>,
    pub(super) slots: &'ledger mut [ledger::Slot<'s, N>],
    pub(super) live: &'ledger mut stream::Live,
    pub(super) ids: &'ledger mut tx::Table<'s>,
    pub(super) now: time::Instant,
}

pub(in crate::storage::queries) struct Ready<'a, 's> {
    pub(in crate::storage::queries) request: &'a state::Request<'s>,
    pub(in crate::storage::queries) phase: slot::Vacant<'a, tx::Lease<'s>, (), slot::Tagged>,
    pub(in crate::storage::queries) ids: &'a mut tx::Table<'s>,
}

pub(in crate::storage::queries) enum Outcome {
    Commit,
    Defer,
    Fail(error::Kind, ControlFlow<()>),
}

pub(in crate::storage::queries) trait Transport {
    fn send<F: state::Select>(self, branch: index::Branch, ready: Ready<'_, '_>) -> Outcome;
}

impl<const N: usize> Candidate<'_, '_, N> {
    pub(in crate::storage::queries) fn run(self, link: impl Transport) -> ControlFlow<()> {
        let branch = self.claim.branch();
        match branch.family() {
            family::Version::Four => self.take::<net::Ipv4Addr>(branch, link),
            family::Version::Six => self.take::<net::Ipv6Addr>(branch, link),
        }
    }

    fn take<F: state::Select>(
        self,
        branch: index::Branch,
        link: impl Transport,
    ) -> ControlFlow<()> {
        let Self {
            claim,
            slots,
            live,
            ids,
            now,
        } = self;
        let Some(slot) = slots.get_mut(usize::from(branch.lane().raw())) else {
            return claim.discard();
        };
        let Either::Right(query) = slot else {
            return claim.discard();
        };
        let row = F::row(query);
        let state::Branch::Active(request) = &mut row.value else {
            return claim.discard();
        };
        let Some(phase) = row.transaction.vacant() else {
            return claim.discard();
        };
        if request.deadline <= now {
            return ControlFlow::Break(());
        }
        let ready = Ready {
            request,
            phase,
            ids,
        };
        match link.send::<F>(branch, ready) {
            Outcome::Commit => {
                claim.commit();
                ControlFlow::Continue(())
            }
            Outcome::Defer => ControlFlow::Break(()),
            Outcome::Fail(cause, flow) => {
                request.release(live);
                row.value = state::Branch::Failed(cause);
                claim.commit();
                complete(slot, now);
                flow
            }
        }
    }
}

pub(in crate::storage::queries) struct Tcp<'a, 'view, 'turn, 'd, ID: Identity> {
    pub(in crate::storage::queries) id: Id,
    pub(in crate::storage::queries) requests:
        &'a mut request::Requests<'view, 'turn, 'd, Frame, ID>,
    pub(in crate::storage::queries) blocked: &'a mut bool,
}

impl<ID: Identity> Transport for Tcp<'_, '_, '_, '_, ID> {
    fn send<F: state::Select>(self, branch: index::Branch, ready: Ready<'_, '_>) -> Outcome {
        let id = self.id;
        let lease = match ready.ids.try_tcp(branch, id) {
            Ok(lease) => lease,
            Err(cause) => {
                return Outcome::Fail(error::Kind::Identity(cause), ControlFlow::Break(()));
            }
        };
        let value = frames::Builder::new(id, ready.request.name(), F::VERSION).tcp();
        let frame = match egress::NonEmpty::try_new(Frame::new(value, id)) {
            Ok(frame) => frame,
            Err(rejected) => {
                let (frame, cause) = rejected.into_parts();
                ready.ids.release_tcp(lease.cancel(frame));
                return Outcome::Fail(error::Kind::Egress(cause), ControlFlow::Continue(()));
            }
        };
        let frame = match self.requests.admit(frame) {
            Ok(request::Admission::Ready(output)) => {
                output.push();
                ready.phase.insert(lease.commit(tx::Commit::new(id)));
                return Outcome::Commit;
            }
            Ok(request::Admission::Rejected(rejected)) => {
                let (frame, cause) = rejected.into_parts();
                ready.ids.release_tcp(lease.cancel(frame.into_inner()));
                return Outcome::Fail(
                    error::Kind::Close {
                        reason: close::Reason::Egress(cause),
                    },
                    ControlFlow::Continue(()),
                );
            }
            Err(frame) => frame,
            Ok(request::Admission::Saturated(frame)) => {
                *self.blocked = true;
                frame
            }
        };
        ready.ids.release_tcp(lease.cancel(frame.into_inner()));
        Outcome::Defer
    }
}
