use dope::core::dope_sys::io::reactor::{complete::flags::Flow, event::Reclaimed};
use std::{net, time};

use dope::{
    core::{
        Errno,
        dope_sys::table::closed::File,
        driver::{
            route::{self, KeyTag, kind::Kind},
            settings::{self, claim},
        },
        io::datagram::ReceiveError,
    },
    manifold::timing::Balanced,
};
use dope_dns::{config, storage, topology::Plan};

pub struct Received<'a>(&'a mut Vec<ReceiveError>);

impl dope_dns::Report for Received<'_> {
    fn receive(&mut self, cause: ReceiveError) {
        self.0.push(cause);
    }
}

type Prepared<'a, const O: usize, const L: usize, const A: usize> = (
    storage::Plan<L, A>,
    Plan<KeyTag<0>, KeyTag<1>, O, L, A, Received<'a>>,
    settings::Config,
);

pub(crate) fn prepare<const OUTBOUND: usize, const LANES: usize, const ADDRESSES: usize>(
    config: config::Config,
    received: &mut Vec<ReceiveError>,
) -> Prepared<'_, OUTBOUND, LANES, ADDRESSES> {
    let storage = storage::Plan::new(config).expect("DNS storage");
    let resolver = Plan::new(Default::default(), Received(received)).expect("DNS resolver");
    let needs = claim::Needs::from_tree(&resolver).expect("DNS resource claim");
    let layout = needs.resolve::<Balanced>().expect("DNS layout");
    (storage, resolver, layout)
}

pub(crate) fn shutdown(report: crate::common::Reported) -> Result<(), crate::common::Reported> {
    match report {
        Reclaimed::Shutdown
        | Reclaimed::Close {
            file: File::Closed(Ok(())),
            reactor: Ok(()),
            ..
        } => Ok(()),
        report => Err(report),
    }
}

pub(crate) fn reclaim(report: crate::common::Reported) -> Result<(), crate::common::Reported> {
    match report {
        Reclaimed::Recv {
            result: Err(Errno::CANCELED),
            flow: Flow::Last,
            ..
        } => Ok(()),
        Reclaimed::RecvRoute {
            target,
            result: Err(Errno::CANCELED),
            flow: Flow::Last,
        } if target.kind() == Ok(Kind::Recv)
            && [
                route::Id::fixed::<0>().into(),
                route::Id::fixed::<1>().into(),
            ]
            .contains(&target.route()) =>
        {
            Ok(())
        }
        report => shutdown(report),
    }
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
