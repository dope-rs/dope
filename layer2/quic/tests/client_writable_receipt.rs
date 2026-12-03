use crate::common::peer;
use common::suite::peers::tls;
pub mod common;

use common::recovery;
use common::retry::writable::Callback;
use common::retry::{
    ENDPOINT, Events, Finish,
    traces::Immediate,
    writable::{App, Connected, Observed, Peer, Stage},
};
use dope::core::driver::{route::Id, storage};
use dope::{
    core::executor::session,
    runtime::shutdown,
};
use dope_quic::client::{self, EndpointSpec, SlotId, build};
use dope_quic::conn::life::options::Options;
use dope_quic::proto::{datagram::Arena, param};
use dope_quic::runtime::endpoint::client::Plan;
use dope_quic::runtime::mux::handler::writable::Receipt;
use dope_test::harness::scenario::TIMEOUT;
use std::cell::{Cell, RefCell};
use std::{rc::Rc, time::Duration};

#[test]
fn retains_stage_receipt() {
    let (signing, pubkey) = peer::raw(0x6c).expect("raw identity");
    let params = param::Set::builder()
        .idle_ms(30_000)
        .datagram(Some(1200))
        .try_build()
        .expect("datagram parameters");
    let peer = Peer::new(
        signing.server().expect("server TLS"),
        Options::try_from(params.clone()).expect("peer options"),
    )
    .expect("peer setup");
    let options = Options::try_from(params).expect("client options");
    let address = peer.addr().expect("peer address");
    let peers = peer.observations();
    let dial = Plan::<1>::new("127.0.0.1:0".parse().expect("client address"), ENDPOINT)
        .expect("client plan");
    let (source, stop) = shutdown::Pair::new().expect("shutdown pair").split();
    let executor = recovery::executor(
        source,
        Events::settings(8, dial.as_ref()).expect("driver settings"),
    );
    let arena = Arena::try_new(2, 1200).expect("packet owners");
    let done = Rc::new(Cell::new(Vec::new()));
    let retry = Immediate::default();
    let mut teardown = recovery::Teardown::new([Id::fixed::<1>()]);
    let result = executor.run(storage::Value::new(arena), (), |(), loan, core| {
        let arena = loan.pinned().get_ref();
        let observed = Rc::new(RefCell::new(Observed::default()));
        let (client, next, timeout) = {
            let driver = core.driver();
            let now = driver.driver_ref().clock().now();
            let timeout = now.try_add(Duration::from_secs(2)).expect("deadline");
            let client = build::Builder::owned(
                vec![EndpointSpec {
                    addr: address,
                    authority: tls::client(pubkey).expect("client TLS authority"),
                }],
                options,
                Connected::new(|event: Result<SlotId, Callback<'_>>| {
                    event.expect("only connected events");
                }),
                retry.clone(),
                client::Config {
                    event_budget: 1,
                    retry_budget: 1,
                },
            )
            .bind(dial, driver)
            .expect("client endpoint");
            (client, now.into(), timeout)
        };
        session::Session::run_for(core,
                App {
                    client,
                    peer,
                    arena,
                    stage: Stage::Connect,
                    finish: Finish {
                        stop: Some(stop),
                        done: Rc::clone(&done),
                    },
                    observed: Rc::clone(&observed),
                    timeout,
                    next,
                },
                TIMEOUT,
                |app| app.run(TIMEOUT).map(|_| ()),
            )
            .expect("session finish")
            .expect("application finish");
        let observed = observed.borrow();
        assert!(observed.error.is_none(), "writable progress failed");
        assert!(
            observed
                .owners
                .iter()
                .all(|(returned, original)| returned == original)
        );
        assert!(observed.payloads.iter().all(|payload| payload == &[2; 32]));
        assert_eq!(observed.available, [0]);
        assert_eq!(observed.ready, [Receipt::Ready]);
        assert_eq!(observed.idle, [Receipt::Idle; 3]);
        arena.available()
    }, &mut teardown);
    let free = *result.as_ref().map_err(|error| error.cause()).expect("native driver retirement");
    assert!(retry.0.get().is_none());
    let peers = peers.borrow();
    assert_eq!(peers.certificates, 0);
    assert!(
        peers
            .owners
            .iter()
            .all(|(stored, current)| stored == current)
    );
    teardown.verify().expect("endpoint retirement");
    let done = done.take();
    assert!(matches!(done.as_slice(), [Ok(())]), "{done:?}");
    assert_eq!(free, 2);
}
