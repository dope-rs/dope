use std::{marker, mem};

use crate::network::conn::pool::change;
use dope_core::driver::{
    self,
    route::{Identity, KeyTag},
    settings::{self, Domain, DomainSum, claim, errors},
};
use dope_runtime::random;
use dope_net::link::egress::data;
use o3::base::time::Positive;
use session::{
    codec::{self, staging},
    ingress::{self, Source, origin},
};

use crate::{
    app::{creation, env},
    client::{conn::engine::Machine, session, side, side::registry},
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
    const DOMAINS: Result<Domain, DomainSum>;
    type Authority: origin::Policy;
    type Staging: staging::Policy;
}

impl<P: staging::Policy> Input for Local<P> {
    const DOMAINS: Result<Domain, DomainSum> =
        <origin::Local as origin::Policy>::DOMAINS.combine(<P as staging::Seal>::DOMAINS);
    type Authority = origin::Local;
    type Staging = P;
}

impl<P: staging::Policy> Input for External<P> {
    const DOMAINS: Result<Domain, DomainSum> =
        <origin::External as origin::Policy>::DOMAINS.combine(<P as staging::Seal>::DOMAINS);
    type Authority = origin::External;
    type Staging = P;
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub struct Standard;

#[derive(Clone, Copy, PartialEq, Eq)]
pub struct Side;

#[derive(PartialEq, Eq)]
pub struct Plan<ID: Identity, const MAX: usize, M = Standard, A = Local, B = Spec> {
    layout: Layout<ID, MAX, M, A>,
    state: B,
}

impl<ID: Identity, const MAX: usize, M, A> Plan<ID, MAX, M, A> {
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
    ) -> Plan<ID, MAX, M, A, client::Config<'d, W>>
    where
        A: Input,
    {
        let config = self.state.bind(self.layout.capacities(), hash, wire);
        Plan {
            layout: self.layout,
            state: config,
        }
    }
}

impl<ID: Identity, const MAX: usize, A: Input> Plan<ID, MAX, Standard, A> {
    pub fn new(count: usize, spec: Spec) -> Result<Self, errors::Claim> {
        Layout::<ID, MAX, Standard, A>::new(count).map(|layout| layout.into_plan(spec))
    }
}

impl<'d, ID: Identity + 'd, const MAX: usize, A: Input, W>
    Plan<ID, MAX, Standard, A, client::Config<'d, W>>
{
    pub fn prepare<'w, N, S, H, R, I, E, const ENDPOINTS: usize>(
        self,
        limits: ingress::Plan<S>,
        failure: H,
        app: N,
        set: service::Snapshot<
            service::Endpoint<I, <<E as env::Spec>::Transport as dope_net::Transport>::Addr>,
            ENDPOINTS,
        >,
        driver: &mut driver::Local<'d>,
    ) -> Result<
        Machine<
            'w,
            'd,
            ID,
            N,
            service::Pool<
                'd,
                ID,
                <E as env::Spec>::Transport,
                R,
                I,
                ENDPOINTS,
                discover::Silent<MAX>,
            >,
            E,
            side::Disabled,
            H,
        >,
        creation::Error,
    >
    where
        'd: 'w,
        N: session::Parser<'w, 'd, E::Wire, ID, Codec: codec::Codec<Staging = A::Staging>>,
        S: Source<'d, Authority = A::Authority>,
        E: env::Spec,
        E::Wire: wire::Spec + 'd,
        E::Transport: dope_net::Transport,
        I: Eq,
        R: sync::Policy,
        W: change::Prepare<'w, 'd, ID, E::Wire>,
    {
        self.state
            .prepare::<N, R, I, E, ENDPOINTS, discover::Silent<MAX>, side::Disabled, S, H, ID>(
                limits,
                failure,
                app,
                client::Seed {
                    feedback: discover::Silent,
                    snapshot: Some(set),
                },
                side::Disabled,
                driver,
            )
    }

    pub fn watch<'w, N, S, H, D, R, I, E, const ENDPOINTS: usize>(
        self,
        limits: ingress::Plan<S>,
        failure: H,
        app: N,
        set: service::Snapshot<
            service::Endpoint<I, <<E as env::Spec>::Transport as dope_net::Transport>::Addr>,
            ENDPOINTS,
        >,
        demand: D,
        driver: &mut driver::Local<'d>,
    ) -> Result<
        Machine<
            'w,
            'd,
            ID,
            N,
            service::Pool<
                'd,
                ID,
                <E as env::Spec>::Transport,
                R,
                I,
                ENDPOINTS,
                discover::Watched<D>,
            >,
            E,
            side::Disabled,
            H,
        >,
        creation::Error,
    >
    where
        'd: 'w,
        N: session::Parser<'w, 'd, E::Wire, ID, Codec: codec::Codec<Staging = A::Staging>>,
        S: Source<'d, Authority = A::Authority>,
        E: env::Spec,
        E::Wire: wire::Spec + 'd,
        E::Transport: dope_net::Transport,
        I: Eq,
        R: sync::Policy,
        D: discover::Demand<'d, Endpoint = I>,
        W: change::Prepare<'w, 'd, ID, E::Wire>,
    {
        self.state
            .prepare::<N, R, I, E, ENDPOINTS, discover::Watched<D>, side::Disabled, S, H, ID>(
                limits,
                failure,
                app,
                client::Seed {
                    feedback: discover::Gate::new(demand),
                    snapshot: Some(set),
                },
                side::Disabled,
                driver,
            )
    }

    pub fn discover<'w, N, S, H, R, I, E, const ENDPOINTS: usize>(
        self,
        limits: ingress::Plan<S>,
        failure: H,
        app: N,
        driver: &mut driver::Local<'d>,
    ) -> Result<
        Machine<
            'w,
            'd,
            ID,
            N,
            service::Pool<'d, ID, <E as env::Spec>::Transport, R, I, ENDPOINTS>,
            E,
            side::Disabled,
            H,
        >,
        creation::Error,
    >
    where
        'd: 'w,
        N: session::Parser<'w, 'd, E::Wire, ID, Codec: codec::Codec<Staging = A::Staging>>,
        S: Source<'d, Authority = A::Authority>,
        E: env::Spec,
        E::Wire: wire::Spec + 'd,
        E::Transport: dope_net::Transport,
        I: Eq,
        R: sync::Policy,
        W: change::Prepare<'w, 'd, ID, E::Wire>,
    {
        self.state
            .prepare::<N, R, I, E, ENDPOINTS, (), side::Disabled, S, H, ID>(
                limits,
                failure,
                app,
                client::Seed {
                    feedback: discover::Notify::new(),
                    snapshot: None,
                },
                side::Disabled,
                driver,
            )
    }
}

impl<ID: Identity, const MAX: usize, A: Input> Plan<ID, MAX, Side, A> {
    pub fn try_new(count: usize, spec: Spec) -> Result<Self, errors::Claim> {
        Layout::<ID, MAX, Side, A>::try_new(count).map(|layout| layout.into_plan(spec))
    }
}

impl<'d, ID: Identity + 'd, const MAX: usize, A: Input, W>
    Plan<ID, MAX, Side, A, client::Config<'d, W>>
{
    pub fn prepare<'r, N, S, H, K, R, I, E, const ENDPOINTS: usize>(
        self,
        limits: ingress::Plan<S>,
        failure: H,
        app: N,
        mode: side::Enabled<&'r registry::Registry<'d, K, ID>>,
        set: service::Snapshot<
            service::Endpoint<I, <<E as env::Spec>::Transport as dope_net::Transport>::Addr>,
            ENDPOINTS,
        >,
        driver: &mut driver::Local<'d>,
    ) -> Result<
        Machine<
            'd,
            'd,
            ID,
            N,
            service::Pool<
                'd,
                ID,
                <E as env::Spec>::Transport,
                R,
                I,
                ENDPOINTS,
                discover::Silent<MAX>,
            >,
            E,
            side::Enabled<&'r registry::Registry<'d, K, ID>>,
            H,
        >,
        creation::Error,
    >
    where
        N: session::Parser<'d, 'd, E::Wire, ID, Codec: codec::Codec<Staging = A::Staging>>,
        S: Source<'d, Authority = A::Authority>,
        K: data::raw::StableOwner<'d> + 'd,
        E: env::Spec,
        E::Wire: wire::Spec + 'd,
        E::Transport: dope_net::Transport,
        I: Eq,
        R: sync::Policy,
        W: change::Prepare<'d, 'd, ID, E::Wire>,
    {
        self.state
            .prepare::<N, R, I, E, ENDPOINTS, discover::Silent<MAX>, _, S, H, ID>(
                limits,
                failure,
                app,
                client::Seed {
                    feedback: discover::Silent,
                    snapshot: Some(set),
                },
                mode,
                driver,
            )
    }
}

impl<ID: Identity, const MAX: usize, M, A, B> settings::Resource for Plan<ID, MAX, M, A, B>
where
    Layout<ID, MAX, M, A>: settings::Resource,
{
    fn include_in(&self, needs: claim::Needs) -> Result<claim::Needs, errors::Claim> {
        self.layout.include_in(needs)
    }
}

const _: [(); mem::size_of::<Local>()] = [(); 0];
const _: [(); mem::size_of::<External<staging::Direct>>()] = [(); 0];
const _: [(); mem::size_of::<Layout<KeyTag<0>, 1>>()] = [(); 2 * mem::size_of::<u32>()];
const _: [(); mem::size_of::<Layout<KeyTag<0>, 1, Side, External<staging::Direct>>>()] =
    [(); 2 * mem::size_of::<u32>()];
