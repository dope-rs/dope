use crate::client::conn::engine::{
    Drive, Receipt, Record, Storage,
    liveness::{self, Links},
};
use crate::{
    app::{creation, env, receive::Owned},
    client::{
        self,
        app::{self, resume},
        attempt,
        side::mode::Mode,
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
    route::{Identity, indices, table::conn::Capacity},
};
use dope_net::link::egress::Config;
use o3::base::num::Epoch;
use std::mem::ManuallyDrop;

pub(super) fn reserve<'w, 'd: 'w, ID: Identity + 'd, N, S, E, X, R>(
    wire: R,
    app: &N,
    ingress: &Storage<'w, 'd, ID, N, E::Wire>,
    ctl: &S,
    io: X::Transport<<E::Transport as dope_net::Transport>::Prepared>,
    main: Capacity,
    total: Capacity,
    egress: Config,
    driver: &mut driver::Local<'d>,
) -> Result<
    (
        Links<'w, 'd, ID, N, E>,
        liveness::State<'d, ID, <E::Transport as dope_net::Transport>::Prepared, X>,
        Drive<'d, ID>,
    ),
    creation::Error,
>
where
    E: env::Spec,
    E::Wire: wire::Spec + 'd,
    N: app::Application<'w, 'd, E::Wire, ID>,
    S: attempt::Control<'d, E::Transport, ID>,
    X: Mode<'d, ID>,
    R: change::Prepare<'w, 'd, ID, E::Wire>,
{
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
    let (retain, bytes) =
        <N::Continuation as resume::Mode<'w, 'd, E::Wire, N, ID>>::prepare(app, ingress, main)?;
    let wanted = main.scale::<1>();
    let have = ctl.capacity();
    if wanted > have {
        return Err(creation::Error::Attempt(attempt::ResizeError {
            requested: wanted,
            available: have,
        }));
    }
    let setup = demand::Fallible::prepare(egress, main);
    let base = change::raw::Storage::<
        ID,
        N::Send,
        (),
        { client::IOV_CAP },
        _,
        Option<Lease<'d, { client::IOV_CAP }>>,
    >::try_new(setup, driver)?
    .prepare::<E::Wire, Record<'w, 'd, ID, N, E::Wire>, Owned, _, Receipt<'w, 'd, ID, N, E::Wire>>(
        retain, bytes, wire, driver,
    )?;
    let timer = driver.driver_ref().timer();

    let handle = driver.driver_ref();
    let target = handle.targets::<ID>().bind(edge.slot(), Epoch::INITIAL);
    let ready = handle
        .ready()
        .make_slot(target.dispatch())
        .map_err(creation::Error::Ready)?;
    let drive = Drive::new(timer, ready).map_err(creation::Error::Timer)?;
    let bound = outbound::Prepared::<
        ID,
        E::Transport,
        _,
        _,
        _,
        _,
        _,
        { client::IOV_CAP },
        _,
        _,
        _,
        _,
    >::try_reserve(base, total.into(), driver)?;
    let bound = bound.try_flights(driver.storage())?;
    let route = ctl.claim(&mut driver.storage())?;
    let outbound::Prepared {
        prepared,
        flights,
        reservation: outbound,
        addresses: peers,
    } = bound;
    let pool = unsafe { prepared.commit(flights).bind(route) };
    let liveness = match liveness::State::try_new(main.into(), io, timer) {
        Ok(liveness) => liveness,
        Err(error) => {
            drop(pool);
            drop(outbound);
            drop(peers);
            return Err(error);
        }
    };
    Ok((
        Links {
            pool: ManuallyDrop::new(pool),
            outbound,
            addresses: peers,
            primary: main,
        },
        liveness,
        drive,
    ))
}
