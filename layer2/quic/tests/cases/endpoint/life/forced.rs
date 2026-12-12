use std::time::Duration;

use crate::common::{
    peer,
    retry::{BIND, ENDPOINT, Events, traces::Immediate},
    runtime::forced::{App, Client, Observed, PAYLOAD, Server},
    suite::peers::tls,
};
use dope::{
    core::{
        Errno,
        dope_sys::io::reactor::{complete::flags::Flow, event::Reclaimed},
        executor::{
            drive,
            session::{self, PROPAGATE},
        },
    },
    runtime::shutdown,
};
use dope_quic::{
    client::{Config, EndpointSpec, build},
    conn::life::options::Options,
    proto::param,
    runtime::{
        endpoint::{client, server},
        receive,
    },
    stream::release::Cause,
};
use dope_test::harness::Executor;
use dope_test::{harness::scenario::TIMEOUT, reclaim};

#[test]
fn forced_finish_reclaims() {
    let (signing, public) = peer::raw(0x37).expect("identity");
    let params = param::Set::builder()
        .idle_ms(30_000)
        .initial_data(0)
        .local_bidi(0)
        .remote_bidi(0)
        .bidi_count(1)
        .try_build()
        .expect("zero stream credit");
    let server = server::Plan::<0, receive::Copied>::from_params(
        BIND,
        signing.server().expect("server TLS"),
        params.clone(),
        ENDPOINT,
    )
    .expect("server plan");
    let client = client::Plan::<1>::new(BIND, ENDPOINT).expect("client plan");
    let (source, stop) = shutdown::Pair::new().expect("shutdown pair").split();
    let observed = Observed::default();
    observed.stop.set(Some(stop));
    let settings = Events::settings(64, (server.as_ref(), client.as_ref())).expect("driver claims");
    let mut teardown = reclaim::Events::default();
    let timeout = Executor(source, settings)
        .try_run(&mut teardown, |core, [d0, d1]: &mut [_; 2], seed| {
            use crate::common::routes;
            let seeds = routes(seed);
            let (server, client) = {
                let driver = core.driver();
                let server = server
                    .bind(Server(&observed), driver, seeds.0, d0)
                    .expect("server");
                let client = build::Builder::flat(
                    vec![EndpointSpec {
                        addr: server.local_addr(),
                        authority: tls::client(public).expect("client authority"),
                    }],
                    Options::try_from(params).expect("client options"),
                    Client(&observed),
                    Immediate::default(),
                    Config {
                        event_budget: 1,
                        retry_budget: 1,
                    },
                )
                .bind(client, driver, seeds.1, d1)
                .expect("client");
                (server, client)
            };
            let outcome = PROPAGATE.run(core, App { server, client }, Duration::ZERO, |app| {
                app.run(TIMEOUT).map(|_| ())
            });
            matches!(
                outcome,
                Err(session::Error::Quiesce {
                    output: Ok(()),
                    drive: drive::Error::QuiescenceTimeout,
                    disarm: None,
                })
            )
        })
        .expect("driver retirement");
    let mut receives = [None; 2];
    let mut shutdown = false;
    for event in teardown.0 {
        let Reclaimed::Recv { echo, result, flow } = event else {
            assert!(
                matches!(event, Reclaimed::Shutdown) && !shutdown,
                "unexpected native retirement: {event:?}"
            );
            shutdown = true;
            continue;
        };
        let slot = receives
            .iter_mut()
            .find(|slot| slot.is_none_or(|(found, _)| found == echo))
            .expect("only the two endpoint receive flights remain");
        let (_, ended) = slot.get_or_insert((echo, false));
        assert!(!*ended, "one terminal completion per native receive");
        assert!(
            result.is_ok() || matches!((result, flow), (Err(Errno::CANCELED), Flow::Last)),
            "unexpected receive completion: {result:?}, {flow:?}"
        );
        *ended = flow == Flow::Last;
    }
    assert!(
        receives
            .into_iter()
            .all(|entry| matches!(entry, Some((_, true)))),
        "both native receives reached their final completion"
    );
    let failure = observed.unexpected.get();
    assert!(failure.is_none(), "{failure:?}");
    assert!(
        timeout,
        "forced quiescence must preserve the application result"
    );
    assert_eq!(observed.ready.get(), 2);
    assert!(observed.server_closed.get());
    assert!(observed.client_closed.get());
    let (_, charge, cause) = observed.released.get().expect("one retained payload");
    assert!(matches!(cause, Cause::Closed));
    assert_eq!(charge.logical_bytes, PAYLOAD.len());
    assert_eq!(charge.owners, 1);
}
