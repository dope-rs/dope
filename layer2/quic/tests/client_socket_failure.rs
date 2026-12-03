pub mod common;

use std::{net, time::Duration};

use common::{
    peer, recovery,
    retry::{BIND, ENDPOINT, Events, socket, traces::Immediate},
    suite::peers::tls,
};
use dope::{
    core::{
        Errno,
        driver::route::Id,
        executor::{
            drive::clock::{Bound, Span},
            session,
        },
    },
    runtime::shutdown,
};
use dope_quic::{
    client::{self, build},
    conn::life::options::Options,
    runtime::endpoint::client::Plan,
};
use dope_test::harness::scenario::TIMEOUT;

#[test]
fn reports_send_failure() {
    let (_, public) = peer::raw(0x2d).expect("raw identity");
    let dest = net::SocketAddr::from((net::Ipv6Addr::LOCALHOST, 9));
    let native = net::UdpSocket::bind(BIND)
        .expect("IPv4 error oracle")
        .send_to(b"family", dest)
        .err()
        .expect("IPv4 socket cannot send to IPv6");
    let expected = Errno::try_from(native.raw_os_error().expect("native error code"))
        .expect("native address-family error");
    let plan = Plan::<1>::new(BIND, ENDPOINT).expect("IPv4 client endpoint");
    let (source, stop) = shutdown::Pair::new().expect("shutdown pair").split();
    let runtime = recovery::executor(
        source,
        Events::settings(8, plan.as_ref()).expect("driver claims"),
    );
    let mut teardown = recovery::Teardown::new([Id::fixed::<1>()]);
    runtime
        .run(
            (),
            (),
            |(), _, core| {
                let mut events = socket::Events {
                    destination: dest,
                    expected,
                    settled: 0,
                    error: None,
                    terminal: None,
                };
                let (client, bound) = {
                    let driver = core.driver();
                    let bound: Bound<Span> = Duration::from_secs(2).into();
                    let client = build::Builder::owned(
                        vec![client::EndpointSpec {
                            addr: dest,
                            authority: tls::client(public).expect("TLS authority"),
                        }],
                        Options::default(),
                        &mut events,
                        Immediate::default(),
                        client::Config {
                            event_budget: 1,
                            retry_budget: 1,
                        },
                    )
                    .bind(plan, driver)
                    .expect("bound client");
                    (client, bound)
                };
                let outcome = session::Session::run_for(core, client, TIMEOUT, |app| {
                    loop {
                        let mut turn = app.turn(bound)?;
                        if let Some((client, _)) = turn.step() {
                            if client.protocol().error.is_some()
                                || client.protocol().terminal.is_some()
                            {
                                return Ok(());
                            }
                            if client.protocol().settled != 0 {
                                assert_eq!(
                                    client.failure(),
                                    None,
                                    "native failure leaves the endpoint usable"
                                );
                                let _ = turn.finish()?;
                                break;
                            }
                        }
                        turn.wait(bound, Duration::from_millis(10))?;
                    }
                    stop.fire().expect("shutdown signal");
                    app.run(TIMEOUT).map(|_| ())
                });
                assert!(events.error.is_none(), "{:?}", events.error);
                assert!(events.terminal.is_none(), "unexpected stream event");
                outcome
                    .expect("session completion")
                    .expect("application completion");
            },
            &mut teardown,
        )
        .as_ref()
        .map_err(|error| error.cause())
        .expect("native driver retirement");
    teardown.verify().expect("exact receive retirement");
}
