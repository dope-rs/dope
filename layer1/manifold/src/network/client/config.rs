use std::marker::PhantomData;

use crate::network::conn::pool::change;
use dope_core::{driver, driver::route::Identity};
use dope_net::link::egress;
use o3::base::time::Positive;

use crate::{
    app::{creation, env},
    client::{
        conn::engine::Machine,
        session::{self, codec::staging, ingress},
        side,
        side::startup,
    },
    network::wire,
    service::{self, discover, health, sync},
};

pub(crate) type Pooled<'w, 'd, ID, N, E, R, I, const ENDPOINTS: usize, F, X, H> = Machine<
    'w,
    'd,
    ID,
    N,
    service::Pool<'d, ID, <E as env::Spec>::Transport, R, I, ENDPOINTS, F>,
    E,
    X,
    H,
>;

pub(super) type Preparation<'w, 'd, ID, N, E, R, I, const ENDPOINTS: usize, F, X, H> =
    Result<Pooled<'w, 'd, ID, N, E, R, I, ENDPOINTS, F, X, H>, creation::Error>;

pub(super) struct Seed<F, I, A, const N: usize> {
    pub(super) feedback: F,
    pub(super) snapshot: Option<service::Snapshot<service::Endpoint<I, A>, N>>,
}

pub struct Config<'d, W> {
    pub(super) caps: side::Capacities,
    pub(super) backoff: health::Backoff,
    pub(super) wire: W,
    pub(super) egress: egress::Config,
    pub(super) connection_lifetime: Option<Positive>,
    pub(super) _domain: PhantomData<fn(&'d ()) -> &'d ()>,
}

impl<'d, W> Config<'d, W> {
    pub(super) fn prepare<'w, N, R, I, E, const ENDPOINTS: usize, F, X, S, H, ID: Identity + 'd>(
        self,
        limits: ingress::Plan<S>,
        failure: H,
        app: N,
        seed: Seed<
            F::Feedback,
            I,
            <<E as env::Spec>::Transport as dope_net::Transport>::Addr,
            ENDPOINTS,
        >,
        aux: X,
        driver: &mut driver::Local<'d>,
    ) -> Preparation<'w, 'd, ID, N, E, R, I, ENDPOINTS, F, X, H>
    where
        'd: 'w,
        N: session::Parser<'w, 'd, E::Wire, ID>,
        S: ingress::Source<'d>,
        E: env::Spec,
        E::Wire: wire::Spec + 'd,
        E::Transport: dope_net::Transport,
        I: Eq,
        R: sync::Policy,
        F: discover::Driver<'d> + Default,
        X: startup::Startup<'d, ID>,
        W: change::Prepare<'w, 'd, ID, E::Wire>,
    {
        let Self {
            caps,
            backoff: retry,
            wire,
            egress,
            connection_lifetime: ttl,
            _domain: _,
        } = self;
        let cap = caps.primary();
        let opts = <E::Transport as dope_net::Transport>::options(Default::default());
        let Seed { feedback, snapshot } = seed;
        let mut ctl =
            service::Pool::try_new(cap, retry, opts, feedback).map_err(creation::Error::Pool)?;
        if let Some(set) = snapshot {
            ctl.try_sync(set, cap.into())
                .map_err(creation::Error::Service)?;
        }
        let ingress = match staging::Storage::try_new(app.codec(), limits, cap, driver) {
            Ok(ingress) => ingress,
            Err(cause) => {
                drop(app);
                drop(failure);
                return Err(cause);
            }
        };
        Machine::prepare(
            wire,
            (ingress, failure, app),
            ctl,
            aux,
            (caps, egress, ttl),
            driver,
        )
    }
}
