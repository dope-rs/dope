use std::{marker, mem};

use crate::network::conn::pool::change;
use dope_core::driver::{
    self,
    route::{Identity, KeyTag, lease},
    settings::{self, claim, errors},
};
use dope_net::Transport;
use dope_runtime::random;
use o3::base::{cell::region, time::Positive};
use session::{
    codec::{self, staging},
    ingress::{self, Source, origin},
};

use crate::{
    app::env,
    client::{
        session,
        side::{self, startup},
    },
    network::{client, wire},
    service,
    service::{discover, health, sync},
};

mod layout;
mod spec;

pub use layout::Layout;
mod seal;

pub(crate) use seal::Seal;
pub use spec::Spec;

/// Driver-owned ingress authority with statically selected staging.
#[derive(Clone, Copy, PartialEq, Eq)]
pub struct Local<P = staging::Buffered>(marker::PhantomData<fn() -> P>);

/// Externally supplied ingress authority with statically selected staging.
#[derive(Clone, Copy, PartialEq, Eq)]
pub struct External<P = staging::Buffered>(marker::PhantomData<fn() -> P>);

impl<P> Seal for Local<P> {}

impl<P> Seal for External<P> {}

pub trait Input: Seal {
    type Authority: origin::Policy;
    type Staging: staging::Policy;
}

impl<P: staging::Policy> Input for Local<P> {
    type Authority = origin::Local;
    type Staging = P;
}

impl<P: staging::Policy> Input for External<P> {
    type Authority = origin::External;
    type Staging = P;
}

type Domains<A> = (
    <<A as Input>::Authority as origin::Policy>::Domains,
    <<A as Input>::Staging as staging::Seal>::Domains,
);

type Path<ID> = (<ID as Identity>::Path, ());
type Replies<'d, ID> = region::Seed<'d, (Path<ID>, (((),),))>;

pub struct Grant<'d, ID: Identity, A: origin::Policy = origin::Local> {
    pub origin: A::Seed<'d, ID::Path>,
    pub route: lease::Claim<'d, ID>,
    pub stage: region::Seed<'d, Path<ID>, ((((),),),)>,
    pub(in crate::network::client) members: region::Seed<'d, (Path<ID>, ((),))>,
}

impl<'d, ID: Identity, A: origin::Policy> Grant<'d, ID, A> {
    fn split(
        origin: A::Seed<'d, ID::Path>,
        leaf: region::Seed<'d, Path<ID>>,
    ) -> (Self, Replies<'d, ID>) {
        let (route, stage) = lease::Claim::new(leaf);
        let (stage, members) = stage.split();
        let (stage, replies) = stage.split();
        (
            Self {
                origin,
                route,
                stage,
                members,
            },
            replies,
        )
    }
}

impl<'d, ID: Identity> Grant<'d, ID> {
    pub fn new(seed: region::Seed<'d, ID::Path>) -> (Self, Replies<'d, ID>) {
        let (origin, leaf) = seed.split();
        Self::split(origin, leaf)
    }
}

impl<'d, ID: Identity> From<region::Seed<'d, ID::Path>> for Grant<'d, ID> {
    fn from(seed: region::Seed<'d, ID::Path>) -> Self {
        Self::new(seed).0
    }
}

impl<'d, ID: Identity> From<region::Seed<'d, Path<ID>>> for Grant<'d, ID, origin::External> {
    fn from(leaf: region::Seed<'d, Path<ID>>) -> Self {
        Self::split((), leaf).0
    }
}

type Binding<'d, ID, A> = (Grant<'d, ID, <A as Input>::Authority>, &'d mut Domains<A>);

type Bound<'d, ID, const MAX: usize, M, A, W> =
    Plan<ID, MAX, M, A, client::Config<W, Binding<'d, ID, A>>>;

pub trait Mode: Copy {
    const SIDE_SOCKETS: bool;
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub struct Standard;

impl Mode for Standard {
    const SIDE_SOCKETS: bool = false;
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub struct Side;

impl Mode for Side {
    const SIDE_SOCKETS: bool = true;
}

#[derive(PartialEq, Eq)]
pub struct Plan<ID: Identity, const MAX: usize, M = Standard, A = Local, B = Spec> {
    layout: Layout<ID, MAX, M, A>,
    state: B,
}

impl<ID: Identity, const MAX: usize, M, A: Input> Plan<ID, MAX, M, A> {
    #[must_use]
    pub const fn with_ttl(mut self, ttl: Positive) -> Self {
        self.state = self.state.with_ttl(ttl);
        self
    }

    /// Binds the wire owner and domain hash before installing the client.
    pub fn bind<'d, W>(
        self,
        wire: W,
        hash: random::HashState<'d>,
        grant: impl Into<Grant<'d, ID, A::Authority>>,
        domains: &'d mut Domains<A>,
    ) -> Bound<'d, ID, MAX, M, A, W> {
        Plan {
            state: client::Config {
                caps: self.layout.sockets.capacities(),
                backoff: self.state.retry.bind(hash),
                wire,
                egress: self.state.egress,
                ttl: self.state.ttl,
                grant: (grant.into(), domains),
            },
            layout: self.layout,
        }
    }
}

impl<ID: Identity, const MAX: usize, M, P: staging::Policy> Plan<ID, MAX, M, Local<P>> {
    pub fn bind_local<'d, W>(
        self,
        wire: W,
        driver: &driver::Local<'d>,
        grant: impl Into<Grant<'d, ID>>,
        domains: &'d mut Domains<Local<P>>,
    ) -> Bound<'d, ID, MAX, M, Local<P>, W> {
        let hash = random::HashState::new(driver, health::Domain::for_id(ID::ID.raw()));
        self.bind(wire, hash, grant, domains)
    }
}

impl<ID: Identity, const MAX: usize, A: Input> Plan<ID, MAX, Standard, A> {
    pub fn new(count: usize, spec: Spec) -> Result<Self, errors::Claim> {
        Layout::<ID, MAX, Standard, A>::new(count).map(|layout| layout.into_plan(spec))
    }
}

type Endpoints<I, A, const N: usize> = service::Snapshot<service::Endpoint<I, A>, N>;

pub struct Initial<F, T, const MAX: usize>(Option<T>, marker::PhantomData<fn() -> F>);

impl<T, const MAX: usize> From<T> for Initial<discover::Silent<MAX>, T, MAX> {
    fn from(set: T) -> Self {
        Self(Some(set), marker::PhantomData)
    }
}

impl<T, const MAX: usize> From<()> for Initial<(), T, MAX> {
    fn from(_: ()) -> Self {
        Self(None, marker::PhantomData)
    }
}

impl<'d, ID: Identity + 'd, const MAX: usize, A: Input, W> Bound<'d, ID, MAX, Standard, A, W> {
    pub fn prepare<'w, N, F, H, R, I, E, const ENDPOINTS: usize>(
        self,
        limits: ingress::Plan<impl Source<'d, ID, Authority = A::Authority>>,
        failure: H,
        app: N,
        initial: impl Into<Initial<F, Endpoints<I, <E::Transport as Transport>::Addr, ENDPOINTS>, MAX>>,
        driver: &mut driver::Local<'d>,
    ) -> client::Preparation<'w, 'd, ID, N, E, R, I, ENDPOINTS, F, side::Disabled, H>
    where
        'd: 'w,
        N: session::Parser<'w, 'd, E::Wire, ID, Codec: codec::Codec<Staging = A::Staging>>,
        F: discover::Driver<'d, Feedback: Default> + Default,
        E: env::Spec,
        E::Wire: wire::Spec + 'd,
        I: Eq,
        R: sync::Policy,
        W: change::Prepare<'w, 'd, ID, E::Wire>,
    {
        self.state.prepare(
            limits,
            (failure, app),
            F::Feedback::default(),
            initial.into().0,
            side::Disabled,
            driver,
        )
    }

    pub fn watch<'w, N, S, H, D, R, I, E, const ENDPOINTS: usize>(
        self,
        limits: ingress::Plan<S>,
        failure: H,
        app: N,
        set: Endpoints<I, <E::Transport as Transport>::Addr, ENDPOINTS>,
        demand: D,
        driver: &mut driver::Local<'d>,
    ) -> client::Preparation<
        'w,
        'd,
        ID,
        N,
        E,
        R,
        I,
        ENDPOINTS,
        discover::Watched<D>,
        side::Disabled,
        H,
    >
    where
        'd: 'w,
        N: session::Parser<'w, 'd, E::Wire, ID, Codec: codec::Codec<Staging = A::Staging>>,
        S: Source<'d, ID, Authority = A::Authority>,
        E: env::Spec,
        E::Wire: wire::Spec + 'd,
        I: Eq,
        R: sync::Policy,
        D: discover::Demand<'d, Endpoint = I>,
        W: change::Prepare<'w, 'd, ID, E::Wire>,
    {
        self.state.prepare(
            limits,
            (failure, app),
            discover::Gate::new(demand),
            Some(set),
            side::Disabled,
            driver,
        )
    }
}

impl<ID: Identity, const MAX: usize, A: Input> Plan<ID, MAX, Side, A> {
    pub fn try_new(count: usize, spec: Spec) -> Result<Self, errors::Claim> {
        Layout::<ID, MAX, Side, A>::new(count).map(|layout| layout.into_plan(spec))
    }
}

impl<'d, ID: Identity + 'd, const MAX: usize, A: Input, W> Bound<'d, ID, MAX, Side, A, W> {
    pub fn prepare<N, S, H, G, R, I, E, const ENDPOINTS: usize>(
        self,
        limits: ingress::Plan<S>,
        failure: H,
        app: N,
        mode: side::Enabled<G>,
        set: Endpoints<I, <E::Transport as Transport>::Addr, ENDPOINTS>,
        driver: &mut driver::Local<'d>,
    ) -> client::Preparation<
        'd,
        'd,
        ID,
        N,
        E,
        R,
        I,
        ENDPOINTS,
        discover::Silent<MAX>,
        side::Enabled<G>,
        H,
    >
    where
        N: session::Parser<'d, 'd, E::Wire, ID, Codec: codec::Codec<Staging = A::Staging>>,
        S: Source<'d, ID, Authority = A::Authority>,
        side::Enabled<G>: startup::Startup<'d, ID>,
        E: env::Spec,
        E::Wire: wire::Spec + 'd,
        I: Eq,
        R: sync::Policy,
        W: change::Prepare<'d, 'd, ID, E::Wire>,
    {
        self.state.prepare(
            limits,
            (failure, app),
            discover::Silent,
            Some(set),
            mode,
            driver,
        )
    }
}

impl<ID: Identity, const MAX: usize, M, A: Input, B> settings::Resource for Plan<ID, MAX, M, A, B> {
    type Domains = Domains<A>;

    fn include_in(&self, needs: claim::Needs) -> Result<claim::Needs, errors::Claim> {
        self.layout.include_in(needs)
    }
}

const _: [(); mem::size_of::<Local>()] = [(); 0];
const _: [(); mem::size_of::<External<staging::Direct>>()] = [(); 0];
const _: [(); mem::size_of::<Layout<KeyTag<0>, 1>>()] = [(); 2 * mem::size_of::<u32>()];
const _: [(); mem::size_of::<Layout<KeyTag<0>, 1, Side, External<staging::Direct>>>()] =
    [(); 2 * mem::size_of::<u32>()];
