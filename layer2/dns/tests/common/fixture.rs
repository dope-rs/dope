use dope::core::dope_sys::io::reactor::{
    complete::flags::Flow,
    event::{Reclaimed, kind::Recv},
};
use std::{net, time};

use dope::{
    core::{
        Errno,
        dope_sys::table::closed::File,
        driver::{
            self,
            route::{self, KeyTag, table::Parts},
            settings::{self, claim, errors},
            storage::Loan,
        },
        io::datagram::ReceiveError,
        topology::lending,
    },
    manifold::{app::creation, timing::Balanced},
};
use dope_dns::{config, storage, topology};
use dope_test::reclaim::Events;
use o3::base::cell::region;
use topology::Plan;

pub struct Received<'a>(&'a mut Vec<ReceiveError>);

impl dope_dns::Report for Received<'_> {
    fn receive(&mut self, cause: ReceiveError) {
        self.0.push(cause);
    }
}

type Resolver<'a, const O: usize, const L: usize, const A: usize> =
    Plan<KeyTag<0>, KeyTag<1>, O, L, A, Received<'a>>;

type Prepared<'a, const O: usize, const L: usize, const A: usize> =
    (storage::Plan<L, A>, Resolver<'a, O, L, A>, settings::Config);

pub(crate) fn bind<'a, 'life, 's: 'life, 'd: 's, const O: usize, const L: usize, const A: usize>(
    plan: Resolver<'a, O, L, A>,
    storage: Loan<'life, 's, 'd, storage::Plan<L, A>>,
    driver: &mut driver::Local<'d>,
    domains: &'d mut <Resolver<'a, O, L, A> as settings::Resource>::Domains,
    seed: region::Seed<'d, ((), ())>,
) -> Result<
    impl lending::Root<
        'd,
        Provider = dope_dns::Resolver<'life, 's, 'd, KeyTag<0>, KeyTag<1>, L, A, Received<'a>>,
    > + lending::Resume<'d>
    + use<'a, 'life, 's, 'd, O, L, A>,
    creation::Error,
> {
    let (routes, udp) = seed.split().1.split();
    plan.bind(
        storage.pinned().get_ref(),
        driver,
        udp.rank::<0>(),
        routes.split().1.rank::<1>(),
        domains,
    )
}

#[derive(Debug)]
pub enum Prepare {
    Storage(storage::Error),
    Resolver(topology::Prepare),
    Claim(errors::Claim),
}

pub(crate) fn prepare<const OUTBOUND: usize, const LANES: usize, const ADDRESSES: usize>(
    config: config::Config,
    received: &mut Vec<ReceiveError>,
) -> Result<Prepared<'_, OUTBOUND, LANES, ADDRESSES>, Prepare> {
    let storage = storage::Plan::new(config).map_err(Prepare::Storage)?;
    let resolver = Plan::new(Default::default(), Received(received)).map_err(Prepare::Resolver)?;
    let layout = claim::Needs::from_tree(&resolver)
        .and_then(|needs| needs.resolve::<Balanced>())
        .map_err(Prepare::Claim)?;
    Ok((storage, resolver, layout))
}

pub(crate) fn reclaim<const RECEIVE: bool>(reports: Events) -> Result<(), super::Reported> {
    fn is_recv<const ID: u8>(target: route::Token) -> bool {
        let parts = Parts::<KeyTag<ID, Recv>>::new(target.slot(), target.epoch());
        target == route::Token::from_parts(parts)
    }

    for report in reports.0 {
        match report {
            Reclaimed::Shutdown
            | Reclaimed::Close {
                file: File::Closed(Ok(())),
                reactor: Ok(()),
                ..
            } => {}
            Reclaimed::Recv {
                result: Err(Errno::CANCELED),
                flow: Flow::Last,
                ..
            } if RECEIVE => {}
            Reclaimed::RecvRoute {
                target,
                result: Err(Errno::CANCELED),
                flow: Flow::Last,
            } if RECEIVE && (is_recv::<0>(target) || is_recv::<1>(target)) => {}
            report => return Err(report),
        }
    }
    Ok(())
}

pub const SERVER: net::SocketAddr =
    net::SocketAddr::new(net::IpAddr::V4(net::Ipv4Addr::LOCALHOST), 53);

pub(crate) fn configure(servers: config::Servers, attempts: u8) -> config::Config {
    config::Config {
        bind: net::SocketAddr::from(([127, 0, 0, 1], 0)),
        servers,
        query: config::Query {
            attempt_timeout: time::Duration::from_secs(1),
            total_timeout: time::Duration::from_secs(u64::from(attempts.max(1))),
            attempts,
        },
        refresh: config::Refresh {
            minimum: time::Duration::from_millis(10),
            backoff: config::Backoff {
                base: time::Duration::from_millis(10),
                max: time::Duration::from_secs(1),
            },
            maximum_ttl: time::Duration::from_secs(60),
            before: time::Duration::from_secs(5),
            stale: time::Duration::from_secs(5),
        },
    }
}
