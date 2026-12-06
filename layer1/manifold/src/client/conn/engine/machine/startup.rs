use crate::client::conn::engine::{
    Drive, Machine, Peers, Receipt, Record, State, Storage,
    liveness::{self, Links},
    shutdown::state,
};
use crate::{
    app::{creation, env, receive::Owned},
    client::{
        self,
        app::{self, resume},
        attempt,
        side::{self, mode::Mode, startup::Startup},
    },
    network::{
        conn::{
            egress::{reserve::demand, storage::Lease},
            pool::{change, outbound},
        },
        wire,
    },
};
use dope_core::driver::{
    self,
    route::{Identity, indices},
};
use dope_net::link::egress::Config;
use o3::base::{num::Epoch, time::Positive};
use std::mem::ManuallyDrop;

impl<'w, 'd: 'w, ID: Identity + 'd, N, S, E, X, F> Machine<'w, 'd, ID, N, S, E, X, F>
where
    E: env::Spec,
    E::Wire: wire::Spec + 'd,
    N: app::Application<'w, 'd, E::Wire, ID>,
    S: attempt::Control<'d, E::Transport, ID>,
    X: Mode<'d, ID>,
{
    pub fn prepare<R>(
        wire: R,
        (ingress, failure, app): (Storage<'w, 'd, ID, N, E::Wire>, F, N),
        ctl: S,
        aux: X,
        (caps, egress, ttl): (side::Capacities, Config, Option<Positive>),
        driver: &mut driver::Local<'d>,
    ) -> Result<Self, creation::Error>
    where
        X: Startup<'d, ID>,
        S::Discovery: Default,
        R: change::Prepare<'w, 'd, ID, E::Wire>,
    {
        let (aux, io, total) =
            aux.prepare::<<E::Transport as dope_net::Transport>::Prepared>(caps, driver)?;
        let backend = wire;
        let transport = io;
        let main = caps.primary();
        let count = total.entries().get();
        let capacity = driver.driver_ref().outbound_cap().count().get();
        if count > capacity {
            return Err(creation::Error::Config(
                crate::ConfigError::ConnectorOutboundCapacity {
                    requested: count,
                    available: capacity,
                },
            ));
        }
        let edge = indices::Edge::from(total);
        let (retain, bytes) = <N::Continuation as resume::Mode<'w, 'd, E::Wire, N, ID>>::prepare(
            &app, &ingress, main,
        )?;
        let wanted = main.scale::<1>();
        let have = ctl.capacity();
        if wanted > have {
            return Err(creation::Error::Attempt(attempt::ResizeError {
                requested: wanted,
                available: have,
            }));
        }
        let setup = demand::Fallible::prepare(egress, main);
        let (base, flights) = change::raw::Storage::<
            ID,
            N::Send,
            (),
            { client::IOV_CAP },
            _,
            Option<Lease<'d, { client::IOV_CAP }>>,
        >::try_new(setup, driver)?
        .prepare::<E::Wire, Record<'w, 'd, ID, N, E::Wire>, Owned, _, Receipt<'w, 'd, ID, N, E::Wire>>(
            retain, bytes, backend, driver,
        )?;
        let timer = driver.driver_ref().timer();

        let handle = driver.driver_ref();
        let target = handle.targets::<ID>().bind(edge.slot(), Epoch::INITIAL);
        let ready = handle
            .ready()
            .make_slot(target.dispatch())
            .map_err(creation::Error::Ready)?;
        let drive = Drive::new(timer, ready).map_err(creation::Error::Timer)?;
        let bound = base.try_outbound(flights, total.into(), driver)?;
        let route = ctl.claim(&mut driver.storage())?;
        let outbound::Prepared {
            prepared,
            flights,
            reservation: outbound,
            addresses: peers,
        } = bound;
        let pool = unsafe { prepared.bind(route, flights) };
        let liveness = match liveness::State::try_new(main.into(), transport, timer) {
            Ok(liveness) => liveness,
            Err(error) => {
                drop(pool);
                drop(outbound);
                drop(peers);
                return Err(error);
            }
        };
        let side = aux.start(drive.target());
        Ok(Self {
            peers: Peers {
                links: Links {
                    pool: ManuallyDrop::new(pool),
                    outbound,
                    addresses: peers,
                    primary: main,
                },
                state: State {
                    liveness,
                    app,
                    failure,
                    ingress,
                    controller: ctl,
                    side,
                    shutdown: state::State::new(),
                    connection_lifetime: ttl,
                },
            },
            drive,
            discovery: Default::default(),
        })
    }
}
