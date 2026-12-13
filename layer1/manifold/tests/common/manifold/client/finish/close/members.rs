use dope_manifold::service::sync::State as _;
use {
    crate::common::{
        contract::codec,
        manifold::client::{
            Error::Finish,
            finish::{
                Error::Membership,
                close::observe::{Events, Session},
            },
            side::driver::Driver,
        },
    },
    dope_core::{
        control,
        dope_sys::io::socket::addr,
        driver::{route::KeyTag, schedule::clock},
        executor::root,
        io::socket::{
            self,
            option::{self, Set},
        },
    },
    dope_manifold::{
        app::env::Bundle,
        client::conn::engine,
        network::wire::Identity,
        service::{
            self, Endpoint, Revision, Snapshot,
            discover::{self, Action, Reason},
            observe, sync,
        },
        timing::Balanced,
    },
    dope_net::{Transport, tcp::Tcp},
    dope_test::harness::{
        observe::{Error, Trace},
        signals::{Gate, Progress as _},
    },
    o3::base::cell::region,
    std::{cell::Cell, convert::Infallible, net::SocketAddr, num::NonZero, rc::Rc, task::Poll},
};

type Peers<const N: usize = 1> = Snapshot<Endpoint<u32, SocketAddr>, N>;

pub struct Source<const N: usize = 1> {
    pub(crate) pending: Rc<Cell<Option<Peers<N>>>>,
    pub(crate) failures: Gate,
}

impl<const N: usize> discover::Output for Source<N> {
    type Metadata<'d> = ();
    type Error = Infallible;
}

impl<'d, const N: usize> discover::RefreshAt<'d> for Source<N> {
    fn refresh_at(&mut self, _: clock::Moment<'d>, reason: discover::Reason) {
        if let Reason::Failure(_) = reason {
            self.failures.hit();
        }
    }
}

impl<'d, const N: usize> discover::PollAt<'d> for Source<N> {
    type Snapshot = service::Published<u32, SocketAddr, N>;

    fn is_ready(&self, _: &region::Token<region::Identity<'d, 1>>) -> bool {
        let pending = self.pending.take();
        let ready = pending.is_some();
        self.pending.set(pending);
        ready
    }

    fn poll_at<'out>(
        &mut self,
        _: &mut region::Token<region::Identity<'d, 1>>,
        _: clock::Moment<'d>,
        slot: &'out mut Option<Self::Snapshot>,
    ) -> discover::Action<'d, &'out mut Self::Snapshot, (), Infallible> {
        match self.pending.take() {
            Some(snapshot) => Action::Published {
                snapshot: slot.insert(snapshot.into()),
                metadata: (),
                poll_at: None,
            },
            None => Action::Pending { poll_at: None },
        }
    }
}

#[derive(PartialEq, Eq)]
pub enum Notice {
    Resolved(Revision, Option<u32>),
    Stale(Revision),
    Expired(Revision),
    Reconciled(Revision, service::Change),
    Rejected(service::Reconcile),
}

pub struct Watch(pub(crate) Rc<Trace<Notice, 16>>);

impl<'d, const N: usize> observe::Audit<'d, u32, SocketAddr, Source<N>, N> for Watch {
    fn resolved(&mut self, _: &Source<N>, set: &Peers<N>, _: &()) {
        let id = set.endpoints().first().map(|entry| *entry.id());
        self.0.record(Notice::Resolved(set.revision(), id));
    }

    fn stale(&mut self, _: &Source<N>, rev: Revision) {
        self.0.record(Notice::Stale(rev));
    }

    fn expired(&mut self, _: &Source<N>, rev: Revision) {
        self.0.record(Notice::Expired(rev));
    }

    fn reconciled(&mut self, _: &Source<N>, rev: Revision, change: service::Change) {
        self.0.record(Notice::Reconciled(rev, change));
    }
}

impl<'d, const N: usize> observe::Failure<'d, u32, SocketAddr, Source<N>, N> for Watch {
    fn failed(&mut self, _: &Source<N>, error: Infallible) {
        match error {}
    }

    fn rejected(&mut self, _: &Source<N>, error: service::Reconcile) {
        self.0.record(Notice::Rejected(error));
    }
}

type Connection<'d, R> = engine::Machine<
    'd,
    'd,
    engine::Bundle<
        KeyTag<0>,
        Session<'d, codec::Outbound>,
        service::Pool<'d, KeyTag<0>, Tcp, R, u32, 2, discover::Refreshing<'d, Source<2>, Watch>>,
        Bundle<Tcp, Identity, Balanced>,
    >,
>;

#[derive(Debug)]
pub enum Failure {
    Trace(Error),
    Address(addr::Error),
    Lane,
    Endpoint,
    Marker,
    Quarantined,
    Closed,
    Inactive,
    Withdrawal(u32),
    Epoch,
}

impl<'d, R: sync::Policy> control::Project<'d> for Driver<Connection<'d, R>> {
    type View<'step>
        = &'step Connection<'d, R>
    where
        Self: 'step,
        'd: 'step;

    fn project<'step>(owner: control::Loan<'step, 'd, Self>) -> Self::View<'step>
    where
        'd: 'step,
    {
        &owner.inspect().get_ref().inner
    }
}

#[pin_project::pin_project]
#[derive(dope_gen::Application)]
#[dispatcher(core = ::dope_core)]
#[coordinate]
pub struct Admission<'d, R: sync::Policy> {
    #[pin]
    #[app(control)]
    pub(crate) pool: Driver<Connection<'d, R>>,
    #[dispatcher(state)]
    pub(crate) changes: Rc<Trace<Notice, 16>>,
    #[dispatcher(state)]
    pub(crate) checked: Gate,
    #[dispatcher(state)]
    pub(crate) removed: SocketAddr,
}

impl<'d, R: sync::Policy> Admission<'d, R> {
    fn coordinate(this: admission_coord::Fields<'_, 'd, R>) -> control::Flow {
        let session = this.pool.session();
        if !session.log.has_faults()
            && let Err(cause) = Self::try_check(&this, session)
        {
            session.log.audit.faults.record(Finish(Membership(cause)));
        }
        control::Flow::Idle
    }

    fn try_check(
        this: &admission_coord::Fields<'_, 'd, R>,
        session: &Session<'d, codec::Outbound>,
    ) -> Result<(), Failure> {
        let pass = this.checked.hits();
        match pass {
            0 => {
                if !this
                    .changes
                    .values()
                    .map_err(Failure::Trace)?
                    .iter()
                    .any(|notice| {
                        matches!(notice, Notice::Reconciled(rev, _) if *rev == Revision::new(2))
                    })
                {
                    return Ok(());
                }
            }
            1 if <R::State>::AUTHORITATIVE => {}
            2 if !<R::State>::AUTHORITATIVE => {}
            _ => return Ok(()),
        }
        let mut observed = session.log.events.take();
        let result = Self::try_observe(this, session, pass, &mut observed);
        session.log.events.set(observed);
        result
    }

    fn try_observe(
        this: &admission_coord::Fields<'_, 'd, R>,
        session: &Session<'d, codec::Outbound>,
        pass: u32,
        observed: &mut Events<'d>,
    ) -> Result<(), Failure> {
        if pass == 2 {
            let held = *observed
                .conn
                .iter()
                .find(|id| id.index().get() == 1)
                .ok_or(Failure::Lane)?;
            if observed.quarantined.iter().any(|(id, _, _)| *id == held) {
                return Err(Failure::Quarantined);
            }
            if observed.closed.iter().any(|(id, _)| *id == held) {
                return Err(Failure::Closed);
            }
            if !this.pool.is_active(held) {
                return Err(Failure::Inactive);
            }
            this.checked.hit();
            return Ok(());
        }
        let mut old = None;
        for (index, peer) in observed.peers[..2].iter().enumerate() {
            if peer.into_std().map_err(Failure::Address)? == *this.removed {
                old = Some(observed.conn[index]);
                break;
            }
        }
        let old = old.ok_or(Failure::Endpoint)?;
        if pass == 0 {
            let hits = session.wait_reply.as_ref().ok_or(Failure::Marker)?.hits();
            if hits != 0 {
                return Err(Failure::Withdrawal(hits));
            }
            observed.replies = Some(1);
        } else {
            let Some(&new) = observed.conn[2..]
                .iter()
                .find(|id| id.index() == old.index())
            else {
                return Ok(());
            };
            if new == old {
                return Err(Failure::Epoch);
            }
        }
        this.checked.hit();
        Ok(())
    }
}

pub struct Address {
    pub(crate) addr: SocketAddr,
    pub(crate) chosen: Rc<Trace<SocketAddr, 4>>,
}

pub struct Net;

impl From<&Address> for socket::Inet {
    fn from(addr: &Address) -> Self {
        addr.chosen.record(addr.addr);
        Self::from(&addr.addr)
    }
}

impl Transport for Net {
    type Addr = Address;
    type Prepared = socket::Inet;
    type StreamConfig = ();

    fn options(_: ()) -> option::Set {
        Set::EMPTY
    }
}

pub struct DemandState {
    pub(crate) needed: Cell<bool>,
    pub(crate) pending: Cell<Option<u32>>,
    pub(crate) live: Cell<Option<u32>>,
    pub(crate) withdrawn: Cell<bool>,
}

impl Default for DemandState {
    fn default() -> Self {
        Self {
            needed: Cell::new(true),
            pending: Cell::new(Some(0)),
            live: Cell::new(Some(0)),
            withdrawn: Cell::new(false),
        }
    }
}

pub struct Demand(pub(crate) Rc<DemandState>);

impl<'d> discover::Demand<'d> for Demand {
    type Endpoint = u32;

    fn is_needed(&self, _: &region::Token<region::Identity<'d, 1>>) -> bool {
        let needed = self.0.needed.get();
        if !needed {
            self.0.withdrawn.set(true);
        }
        needed
    }

    fn is_eligible(
        &self,
        endpoint: &Self::Endpoint,
        _: &region::Token<region::Identity<'d, 1>>,
    ) -> bool {
        self.0.pending.get() == Some(*endpoint)
    }

    fn is_retained(
        &self,
        endpoint: &Self::Endpoint,
        _: &region::Token<region::Identity<'d, 1>>,
    ) -> bool {
        let retained = self.0.live.get() == Some(*endpoint);
        if !retained {
            self.0.withdrawn.set(true);
        }
        retained
    }
}

pub struct Quota {
    pub(crate) inner: Demand,
    pub(crate) chosen: Rc<Trace<SocketAddr, 4>>,
    pub(crate) limit: Rc<Cell<NonZero<usize>>>,
}

impl<'d> discover::Demand<'d> for Quota {
    type Endpoint = u32;

    fn is_needed(&self, token: &region::Token<region::Identity<'d, 1>>) -> bool {
        self.inner.is_needed(token)
    }

    fn is_eligible(
        &self,
        endpoint: &Self::Endpoint,
        token: &region::Token<region::Identity<'d, 1>>,
    ) -> bool {
        self.inner.is_eligible(endpoint, token)
            && self
                .chosen
                .values()
                .is_ok_and(|chosen| chosen.len() < self.limit.get().get())
    }

    fn is_retained(
        &self,
        endpoint: &Self::Endpoint,
        token: &region::Token<region::Identity<'d, 1>>,
    ) -> bool {
        self.inner.is_retained(endpoint, token)
    }
}

pub struct Renewal<'a> {
    pub(crate) demand: &'a DemandState,
    pub(crate) limit: &'a Cell<NonZero<usize>>,
    pub(crate) step: &'a Cell<u8>,
}

impl<'d> root::Root<'d> for Renewal<'_> {
    type Output = ();

    fn poll(context: root::Context<'_, 'd, Self>) -> Poll<()> {
        let (this, wake, _, _) = context.into_parts();
        match this.step.get() {
            0 => {
                this.demand.needed.set(false);
                this.limit.set(NonZero::<usize>::MIN.saturating_add(1));
                this.step.set(1);
                wake.wake();
            }
            1 => {
                this.demand.needed.set(true);
                this.step.set(2);
            }
            _ => {}
        }
        Poll::Pending
    }
}
