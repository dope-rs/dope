use std::{marker, mem};

use crate::network::conn::pool::change;
use dope_core::driver::{
    self,
    route::{Identity, KeyTag},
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
    service::{discover, sync},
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

type Grant<'d, ID, A> = (
    <<A as Input>::Authority as origin::Policy>::Seed<'d, <ID as Identity>::Path>,
    region::Seed<'d, (<ID as Identity>::Path, ())>,
    &'d mut Domains<A>,
);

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
        origin: <A::Authority as origin::Policy>::Seed<'d, ID::Path>,
        leaf: region::Seed<'d, (ID::Path, ())>,
        domains: &'d mut Domains<A>,
    ) -> Plan<ID, MAX, M, A, client::Config<W, Grant<'d, ID, A>>> {
        Plan {
            state: client::Config {
                caps: self.layout.sockets.capacities(),
                backoff: self.state.retry.bind(hash),
                wire,
                egress: self.state.egress,
                ttl: self.state.ttl,
                grant: (origin, leaf, domains),
            },
            layout: self.layout,
        }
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

impl<'d, ID: Identity + 'd, const MAX: usize, A: Input, W>
    Plan<ID, MAX, Standard, A, client::Config<W, Grant<'d, ID, A>>>
{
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

impl<'d, ID: Identity + 'd, const MAX: usize, A: Input, W>
    Plan<ID, MAX, Side, A, client::Config<W, Grant<'d, ID, A>>>
{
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
