use std::{mem, net, ops, pin, time, time::Instant};

use dope::{
    core::{
        driver::{
            route::Identity,
            schedule::{app, clock},
        },
        io::datagram::source::Source,
    },
    manifold::{
        client::{app::request, close, deadline},
        network::datagram::{send, socket},
    },
};
use o3::{
    base::{
        Either,
        cell::region,
        time::{Nanos, Positive, Unix},
    },
    buffer::pool,
    depot::index::{Ordinal, set},
    mem::{Lease, Return, quota},
};

use crate::{
    config, lookup,
    lookup::error,
    net::entropy,
    query::family,
    storage::queries::{
        ledger::{sealed, slot},
        state::poll,
    },
    wire::{Id, frames},
};

pub(crate) mod index;
pub(crate) mod ledger;
pub(crate) mod receive;
pub(crate) mod state;
pub(crate) mod stream;
pub(crate) mod tx;

type Index = Ordinal<index::LaneTag, u16>;

type Entry<'s> = set::Entry<
    &'s set::State<index::Branch, u16, { config::MAX_SERVERS + 1 }>,
    index::Branch,
    u16,
    { config::MAX_SERVERS + 1 },
>;

pub(crate) struct Queries<'s, 'd, const LANES: usize, const N: usize> {
    pub(in crate::storage) inner:
        region::Value<region::Identity<'d, 1>, ledger::Ledger<'s, LANES, N>>,
    pub(in crate::storage) lanes: set::State<index::LaneTag, u16, 2, set::Disjoint>,
    pub(crate) config: &'s config::Validated,
}

#[derive(Clone, Copy, Eq, PartialEq)]
pub(crate) enum Submission {
    Committed,
    Deferred,
    Failed(error::Kind),
}

#[must_use = "a pending completion must update its exact ledger lane"]
enum Finish<T> {
    Done(T),
    Complete { value: T, lane: Index },
}

impl<T> Finish<T> {
    fn apply<const LANES: usize, const N: usize>(
        self,
        inner: &mut ledger::Ledger<'_, LANES, N>,
        now: time::Instant,
    ) -> T {
        match self {
            Self::Done(value) => value,
            Self::Complete { value, lane } => {
                inner.complete(lane, now);
                value
            }
        }
    }
}

#[derive(Clone, Copy, Eq, PartialEq)]
pub(crate) enum RetireStream {
    Done,
    Retry,
}

#[derive(Clone, Copy, Eq, PartialEq)]
pub(crate) enum Retirement {
    Resume,
    Expired,
    Fail(error::Kind),
}

impl Retirement {
    pub(crate) const fn from_close(reason: close::Reason) -> Self {
        match reason {
            close::Reason::Local(
                close::LocalOrigin::ApiRequest
                | close::LocalOrigin::SideComplete
                | close::LocalOrigin::OperationCancelled
                | close::LocalOrigin::Superseded
                | close::LocalOrigin::ScheduledRotation
                | close::LocalOrigin::RuntimeShutdown
                | close::LocalOrigin::ResourceFailure,
            )
            | close::Reason::EndpointRetired
            | close::Reason::Timeout(deadline::Kind::Lifetime) => Self::Resume,
            close::Reason::Timeout(deadline::Kind::Inbound) => Self::Expired,
            reason @ (close::Reason::Timeout(deadline::Kind::Connect | deadline::Kind::Send)
            | close::Reason::Capacity(
                close::Capacity::IngressStaging
                | close::Capacity::IngressRetention
                | close::Capacity::Transport
                | close::Capacity::IdentityExhausted,
            )
            | close::Reason::Protocol
            | close::Reason::Receive(_)
            | close::Reason::Ingress(_)
            | close::Reason::Egress(_)
            | close::Reason::Transport
            | close::Reason::Remote) => Self::Fail(error::Kind::Close { reason }),
        }
    }
}

#[derive(Clone, Copy)]
pub(crate) struct StreamStatus {
    pub(crate) pending_for_server: bool,
    pub(crate) live: bool,
    pub(crate) live_for_server: bool,
    pub(crate) transactions: bool,
}

impl StreamStatus {
    pub(crate) fn has_pending<'d, const LANES: usize, const N: usize>(
        queries: &Queries<'_, 'd, LANES, N>,
        token: &region::Token<region::Identity<'d, 1>>,
        server: index::Server,
    ) -> bool {
        token.borrow(&queries.inner).reg.pending.has_server(server)
    }

    pub(crate) fn read<'d, const LANES: usize, const N: usize>(
        queries: &Queries<'_, 'd, LANES, N>,
        token: &region::Token<region::Identity<'d, 1>>,
        server: index::Server,
    ) -> Self {
        let inner = token.borrow(&queries.inner);
        Self {
            pending_for_server: Self::has_pending(queries, token, server),
            live: inner.reg.live.any(),
            live_for_server: inner.reg.live.contains(server),
            transactions: inner.reg.ids.has_stream(),
        }
    }
}

impl<'s, 'd, const LANES: usize, const N: usize> Queries<'s, 'd, LANES, N> {
    pub(in crate::storage::queries) fn get_mut<'a>(
        &'a self,
        token: &'a mut region::Token<region::Identity<'d, 1>>,
    ) -> &'a mut ledger::Ledger<'s, LANES, N> {
        token.borrow_mut(&self.inner)
    }

    pub(in crate::storage::queries) fn is_cancelled(&self, lane: Index) -> bool {
        self.lanes.contains(set::Id::at::<0>(), lane)
    }

    fn take(&self, plane: set::Id<2>) -> Option<Selected<'_, 's, 'd, LANES, N>> {
        Some(Selected {
            queries: self,
            removed: set::Entry::take_front(&self.lanes, plane)?,
        })
    }

    pub(crate) fn cleanup(
        &self,
        token: &mut region::Token<region::Identity<'d, 1>>,
        work: app::Work<'_, '_>,
    ) -> ops::ControlFlow<()> {
        while let Some(lane) = self.take(set::Id::at::<0>()) {
            let Some(_permit) = work.permit() else {
                lane.removed.restore();
                return ops::ControlFlow::Break(());
            };
            sealed::retire(&lane, token);
            lane.removed.insert(set::Id::at::<1>());
        }
        ops::ControlFlow::Continue(())
    }

    pub(crate) fn claim(
        &self,
        token: &mut region::Token<region::Identity<'d, 1>>,
    ) -> Option<Lane<'_, 's, 'd, LANES, N>> {
        let lane = match self.take(set::Id::at::<1>()) {
            Some(lane) => lane,
            None => {
                let lane = self.take(set::Id::at::<0>())?;
                sealed::retire(&lane, token);
                lane
            }
        };
        Some(Lane(Lease::new(lane, ())))
    }

    pub(crate) fn admit_udp<ID: Identity>(
        &self,
        token: &mut region::Token<region::Identity<'d, 1>>,
        now: time::Instant,
        work: app::Work<'_, '_>,
        value: pool::Cursor<pool::Width<{ frames::MAX_QUERY_BYTES }>>,
        random: &mut entropy::Datagram<'_>,
        (socket, sources): (
            pin::Pin<&mut socket::raw::State<'d, ID, frames::Datagram, send::Sourced>>,
            &[Source; config::MAX_SERVERS],
        ),
    ) -> quota::Admission<Submission> {
        let inner = self.get_mut(token);
        let Some(start) = inner.start_udp(now) else {
            return quota::Admission::Empty;
        };
        let Some(_permit) = work.permit() else {
            return quota::Admission::Exhausted;
        };
        let finish = start.start(random, value, socket, sources);
        quota::Admission::Item(finish.apply(inner, now))
    }

    pub(crate) fn submit<ID: Identity>(
        &self,
        token: &mut region::Token<region::Identity<'d, 1>>,
        now: clock::Moment<'d>,
        server: index::Server,
        id: Id,
        requests: &mut request::Requests<'_, '_, 'd, stream::Frame, ID>,
        blocked: &mut bool,
    ) -> stream::Submission {
        if !self.lanes.is_empty(set::Id::at::<0>()) {
            return stream::Submission::Deferred;
        }
        let now = now.into_raw();
        let inner = self.get_mut(token);
        let Some(start) = inner.start_tcp(server, id, now) else {
            return stream::Submission::Deferred;
        };
        let finish = start.submit(requests, blocked);
        finish.apply(inner, now)
    }

    pub(crate) fn has_udp(
        &self,
        token: &region::Token<region::Identity<'d, 1>>,
        spare: usize,
    ) -> bool {
        !self.lanes.is_empty(set::Id::at::<0>())
            || (spare != 0 && token.borrow(&self.inner).reg.pending.has_udp())
    }

    pub(crate) fn has_stream(&self, token: &region::Token<region::Identity<'d, 1>>) -> bool {
        token.borrow(&self.inner).reg.live.any()
    }

    pub(crate) fn has_pending(
        &self,
        token: &region::Token<region::Identity<'d, 1>>,
        server: index::Server,
    ) -> bool {
        self.lanes.is_empty(set::Id::at::<0>()) && StreamStatus::has_pending(self, token, server)
    }

    pub(crate) fn has_live(
        &self,
        token: &region::Token<region::Identity<'d, 1>>,
        server: index::Server,
    ) -> bool {
        token.borrow(&self.inner).reg.live.contains(server)
    }

    pub(crate) fn bind_udp(&self, token: &mut region::Token<region::Identity<'d, 1>>) {
        self.get_mut(token).reg.ids.bind_udp();
    }

    pub(crate) fn exhaust_tcp(
        &self,
        token: &mut region::Token<region::Identity<'d, 1>>,
        cause: error::Kind,
    ) {
        self.get_mut(token).reg.stream_failure.get_or_insert(cause);
    }

    pub(crate) fn fail_udp(
        &self,
        token: &mut region::Token<region::Identity<'d, 1>>,
        id: Id,
        epoch: tx::Epoch,
        server: net::SocketAddr,
        cause: error::Kind,
        now: time::Instant,
    ) {
        let retry = state::Retry::from_config(self.config);
        let inner = self.get_mut(token);
        let Some(branch) = inner.reg.ids.udp_owner(id) else {
            return;
        };
        let lane = branch.lane();
        if self.is_cancelled(lane) {
            return;
        }
        let filter = ledger::Filter::Datagram { id, epoch, server };
        match branch.family() {
            family::Version::Four => {
                inner.fail::<net::Ipv4Addr>(lane, filter, retry, now, cause);
            }
            family::Version::Six => inner.fail::<net::Ipv6Addr>(lane, filter, retry, now, cause),
        }
    }

    pub(crate) fn undo_stream(&self, token: &mut region::Token<region::Identity<'d, 1>>, id: Id) {
        let inner = self.get_mut(token);
        let Some(branch) = inner.reg.ids.stream_owner(id) else {
            return;
        };
        if self.is_cancelled(branch.lane()) {
            return;
        }
        match branch.family() {
            family::Version::Four => inner.rollback::<net::Ipv4Addr>(branch.lane(), id),
            family::Version::Six => inner.rollback::<net::Ipv6Addr>(branch.lane(), id),
        }
    }

    pub(crate) fn retire(
        &self,
        token: &mut region::Token<region::Identity<'d, 1>>,
        server: index::Server,
        end: Retirement,
        now: clock::Moment<'d>,
        work: app::Work<'_, 'd>,
        branches: &mut index::Retirement<LANES>,
    ) -> RetireStream {
        let now = now.into_raw();
        let retry = state::Retry::from_config(self.config);
        let inner = self.get_mut(token);
        if !inner.reg.ids.has_stream() {
            return RetireStream::Done;
        }
        let end = inner.reg.stream_failure.map_or(end, Retirement::Fail);
        loop {
            let Some((branch, next)) = branches.next() else {
                return RetireStream::Done;
            };
            let Some(_permit) = work.permit() else {
                return RetireStream::Retry;
            };
            *branches = next;
            let lane = branch.lane();
            if self.is_cancelled(lane) {
                continue;
            }
            match branch.family() {
                family::Version::Four => {
                    inner.retire::<net::Ipv4Addr>(lane, server, end, retry, now);
                }
                family::Version::Six => {
                    inner.retire::<net::Ipv6Addr>(lane, server, end, retry, now);
                }
            }
        }
    }
}

type Removed<'queries> = set::Entry<
    &'queries set::State<index::LaneTag, u16, 2, set::Disjoint>,
    index::LaneTag,
    u16,
    2,
    set::Id<2>,
>;

struct Selected<'queries, 's, 'd, const LANES: usize, const N: usize> {
    queries: &'queries Queries<'s, 'd, LANES, N>,
    removed: Removed<'queries>,
}

pub(crate) struct Lane<'queries, 's, 'd, const LANES: usize, const N: usize>(
    Lease<Selected<'queries, 's, 'd, LANES, N>>,
);

impl<const LANES: usize, const N: usize> Return for Selected<'_, '_, '_, LANES, N> {
    type Item = ();

    fn return_item(self, (): Self::Item) {
        self.removed.insert(set::Id::at::<0>());
    }
}

impl<'d, const LANES: usize, const N: usize> Lane<'_, '_, 'd, LANES, N> {
    pub(crate) fn start(
        &self,
        token: &mut region::Token<region::Identity<'d, 1>>,
        reason: lookup::Reason,
        unix: Unix<Nanos>,
        name: &crate::host::Name,
        now: clock::Moment<'d>,
    ) -> Result<(), clock::Range<Positive>> {
        let lane = self.0.sink();
        let config = lane.queries.config;
        let hard = now.try_add(config.query.total_timeout)?;
        let (slot, _) = sealed::write(lane, token);
        *slot = Either::Right(state::Query::new(
            reason,
            unix,
            now,
            hard,
            name,
            config,
            slot::entries(slot),
        ));
        Ok(())
    }

    pub(crate) fn poll(
        &self,
        token: &mut region::Token<region::Identity<'d, 1>>,
        now: Instant,
    ) -> poll::State<N> {
        let lane = self.0.sink();
        let retry = state::Retry::from_config(lane.queries.config);
        let (slot, reg) = sealed::write(lane, token);
        slot::poll(slot, now, retry, reg)
    }

    pub(crate) fn is_ready(&self, token: &region::Token<region::Identity<'d, 1>>) -> bool {
        sealed::is_ready(self.0.sink(), token)
    }
}

const _: () =
    assert!(mem::size_of::<Lane<'static, 'static, 'static, 1, 1>>() == 3 * mem::size_of::<usize>());
