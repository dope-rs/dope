use std::marker::PhantomData;

use dope_core::{driver, driver::route::Identity};
use crate::network::connection::pool::change;
use o3::base::time::Positive;
use session::{app, ingress::Source};

use crate::{
    app::{creation, env},
    client::{session, side, side::startup},
    service::{self, discover, health, sync},
};

pub(super) struct Seed<F, I, A, const N: usize> {
    pub(super) feedback: F,
    pub(super) snapshot: Option<service::Snapshot<service::Endpoint<I, A>, N>>,
}

/// Bound client construction settings retained through installation.
pub struct Config<'d, W> {
    pub(super) caps: side::Capacities,
    pub(super) backoff: health::Backoff,
    pub(super) wire: W,
    pub(super) egress: dope_net::link::egress::Config,
    pub(super) connection_lifetime: Option<Positive>,
    pub(super) _domain: PhantomData<fn(&'d ()) -> &'d ()>,
}

impl<'d, W> Config<'d, W> {
    pub(super) fn prepare<
        'w, const MAX: usize, N, R, I, E, const ENDPOINTS: usize, F, X, S, ID: Identity + 'd,
    >(
        self,
        setup: session::Setup<'d, N, S>,
        seed: Seed<F, I, <<E as env::Spec>::Transport as dope_net::Transport>::Addr, ENDPOINTS>,
        aux: X,
        driver: &mut driver::Context<'_, 'd>,
    ) -> Result<super::Engine<'w, 'd, ID, N, R, I, E, ENDPOINTS, F, X>, creation::Error>
    where
        'd: 'w,
        N: session::Target<'d, ID, MAX>,
        S: Source<'d>,
        E: env::Spec,
        E::Wire: 'd,
        E::Transport: dope_net::Transport,
        I: Eq,
        R: sync::Policy,
        F: discover::Access,
        X: startup::Startup<'d, ID>,
        W: change::Prepare<'w, 'd, ID, E::Wire>,
    {
        let Self {
            caps, backoff: retry, wire, egress, connection_lifetime: ttl, _domain: _,
        } = self;
        let cap = caps.primary();
        let opts = <E::Transport as dope_net::Transport>::options(Default::default());
        let Seed { feedback, snapshot } = seed;
        let mut ctl = service::Pool::try_new(cap, retry, opts, feedback)
            .map_err(creation::Error::Pool)?;
        if let Some(set) = snapshot {
            ctl.try_sync(set, cap.into()).map_err(creation::Error::Service)?;
        }
        let app = app::State::try_new(setup, cap, driver)?;
        crate::client::conn::engine::Machine::prepare(wire, app, ctl, aux, caps, egress, ttl, driver)
    }
}
