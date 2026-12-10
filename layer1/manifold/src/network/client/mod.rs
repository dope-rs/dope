use std::marker::PhantomData;

use crate::network::conn::pool::change;
use dope_core::{driver, driver::route::Identity};
use dope_net::{Transport, link::egress};
use o3::base::time::Positive;

use crate::{
    Pooled,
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

pub(crate) mod cycle;
pub mod topology;
pub(crate) mod work;

type Preparation<'w, 'd, ID, N, E, R, I, const ENDPOINTS: usize, F, X, H> =
    Result<Pooled<'w, 'd, ID, N, E, R, I, ENDPOINTS, F, X, H>, creation::Error>;

pub struct Config<'d, W> {
    caps: side::Capacities,
    backoff: health::Backoff,
    wire: W,
    egress: egress::Config,
    connection_lifetime: Option<Positive>,
    _domain: PhantomData<fn(&'d ()) -> &'d ()>,
}

impl<'d, W> Config<'d, W> {
    fn prepare<'w, N, R, I, E, const ENDPOINTS: usize, F, X, S, H, ID: Identity + 'd>(
        self,
        limits: ingress::Plan<S>,
        (failure, app): (H, N),
        feedback: F::Feedback,
        snapshot: Option<
            service::Snapshot<service::Endpoint<I, <E::Transport as Transport>::Addr>, ENDPOINTS>,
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
        let opts = <E::Transport as Transport>::options(Default::default());
        let mut ctl =
            service::Pool::try_new(cap, retry, opts, feedback).map_err(creation::Error::Pool)?;
        if let Some(set) = snapshot {
            ctl.try_sync(&mut set.into(), cap.into())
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
