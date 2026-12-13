use crate::network::conn::pool::change;
use dope_core::driver::{self, route::Identity};
use dope_net::{Transport, link::egress};
use o3::base::time::Positive;
use topology::plan::Grant;

use crate::{
    Pooled,
    app::{creation, env},
    client::{
        conn::engine::Machine,
        session::{
            self,
            codec::{self, staging},
            ingress::{self, origin},
        },
        side,
        side::startup,
    },
    network::wire,
    service::{self, discover, health, sync},
};

pub mod topology;

type Preparation<'w, 'd, ID, N, E, R, I, const ENDPOINTS: usize, F, X, H> =
    Result<Pooled<'w, 'd, ID, N, E, R, I, ENDPOINTS, F, X, H>, creation::Error>;

pub struct Config<W, G> {
    caps: side::Capacities,
    backoff: health::Backoff,
    wire: W,
    egress: egress::Config,
    ttl: Option<Positive>,
    grant: G,
}

impl<'d, W, ID: Identity + 'd, A: origin::Policy, B>
    Config<W, (Grant<'d, ID, A>, &'d mut (A::Domains, B))>
{
    fn prepare<'w, N, R, I, E, const ENDPOINTS: usize, F, X, S, H>(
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
        <N::Codec as codec::Codec>::Staging: staging::Seal<Domains = B>,
        S: ingress::Source<'d, ID, Authority = A>,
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
            ttl,
            grant:
                (
                    Grant {
                        origin,
                        route,
                        stage,
                        members,
                    },
                    domains,
                ),
        } = self;
        let cap = caps.primary();
        let opts = <E::Transport as Transport>::options(Default::default());
        let mut ctl = service::Pool::try_new(cap, retry, opts, feedback, members)
            .map_err(creation::Error::Pool)?;
        if let Some(set) = snapshot {
            ctl.try_sync(&mut set.into(), cap.into())
                .map_err(creation::Error::Service)?;
        }
        let ingress = match staging::Storage::try_new::<ID, S, _, _>(
            app.codec(),
            limits,
            cap,
            origin,
            stage,
            domains,
        ) {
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
            route,
            driver,
        )
    }
}
