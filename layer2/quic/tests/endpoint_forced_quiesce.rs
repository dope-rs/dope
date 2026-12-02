pub mod common;

use std::time::Duration;

use common::{
    peer, recovery,
    retry::{BIND, ENDPOINT, Events, traces::Immediate},
    runtime::forced::{App, Client, Observed, PAYLOAD, Server},
    suite::peers::tls,
};
use dope::{
    core::driver::life::domain,
    core::executor::{drive, session},
    runtime::shutdown,
};
use dope_quic::{
    client::{self, EndpointSpec, build},
    conn::life::options::Options,
    proto::param,
    runtime::{endpoint, receive},
    stream::release::Cause,
};
use dope_test::harness::scenario::TIMEOUT;

#[test]
fn forced_finish_returns_owners_and_delivers_close() {
    let (signing, public) = peer::raw(0x37).expect("identity");
    let params = param::Set::builder()
        .idle_ms(30_000)
        .initial_data(0)
        .local_bidi(0)
        .remote_bidi(0)
        .bidi_count(1)
        .try_build()
        .expect("zero stream credit");
    let server = endpoint::server::Plan::<0, receive::Copied>::from_params(
        BIND,
        signing.server().expect("server TLS"),
        params.clone(),
        ENDPOINT,
    )
    .expect("server plan");
    let client = endpoint::client::Plan::<1>::new(BIND, ENDPOINT).expect("client plan");
    let (source, stop) = shutdown::Pair::new().expect("shutdown pair").split();
    let observed = Observed::default();
    observed.stop.set(Some(stop));
    let generation = recovery::executor(
        source,
        Events::settings(64, (server.as_ref(), client.as_ref())).expect("driver claims"),
    );
    let mut retirement = domain::Teardown::default();
    generation
        .run(
            &mut retirement,
            (),
            (),
            |_, _, core| {
                let (server, client) = {
                    let driver = core.driver();
                    let server = server.bind(Server(&observed), driver).expect("server");
                    let client = build::Builder::owned(
                        vec![EndpointSpec {
                            addr: server.local_addr(),
                            authority: tls::client(public).expect("client authority"),
                        }],
                        Options::try_from(params).expect("client options"),
                        Client(&observed),
                        Immediate::default(),
                        client::Config {
                            event_budget: 1,
                            retry_budget: 1,
                        },
                    )
                    .bind(client, driver)
                    .expect("client");
                    (server, client)
                };
                let mut completion = session::Completion::new();
                let result = core.with_quiesce(
                    &mut completion,
                    App { server, client },
                    Duration::ZERO,
                    |app| app.run_for(TIMEOUT).map(|_| ()),
                );
                let unexpected = observed.unexpected.get();
                assert!(unexpected.is_none(), "{unexpected:?}");
                assert!(matches!(
                    result,
                    Err(session::Error::Quiesce {
                        output: Ok(()),
                        drive: drive::Error::QuiescenceTimeout,
                        disarm: None,
                    })
                ));
            },
            &mut (),
        )
        .as_ref()
        .map_err(|error| error.cause())
        .expect("driver retirement");
    assert_eq!(observed.ready.get(), 2);
    assert!(observed.server_closed.get());
    assert!(observed.client_closed.get());
    let (_, charge, cause) = observed.released.get().expect("one retained payload");
    assert!(matches!(cause, Cause::Closed));
    assert_eq!(charge.logical_bytes, PAYLOAD.len());
    assert_eq!(charge.owners, 1);
}
