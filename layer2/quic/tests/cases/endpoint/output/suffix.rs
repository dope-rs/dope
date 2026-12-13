use std::{
    net::{Ipv4Addr, SocketAddr, UdpSocket},
    rc::Rc,
    time::Duration,
};

use dope::core::driver::{
    route::{Id, KeyTag},
    settings,
};
use dope::core::executor::session::PROPAGATE;
use dope::manifold::network::datagram::plan::{Config, Plan};
use dope::manifold::network::datagram::send;
use dope_quic::runtime::endpoint;
use dope_test::harness::Executor;
use dope_test::{harness::signals::Gate, turn};
use o3::{
    base::{
        Either::{Left, Right},
        num::Epoch,
    },
    buffer::{bytes::bounded::Suffix, write::Sink as _},
};

use crate::common::runtime::suffix::{App, Observed, Sender};
use crate::common::{recovery, routes};
use settings::claim::Needs;

#[test]
fn returns_allocation() {
    let mut storage = Vec::with_capacity(64);
    storage.extend_from_slice(b"pseudo-prefix");
    let pointer = storage.as_ptr();
    let bytes = storage.capacity();
    let start = storage.len();
    storage.push(b'r');
    let mut suffix = Suffix::try_new(storage, start).expect("suffix");
    suffix.append().write_slice(b"etry-wire").expect("wire");
    {
        let mut tail = suffix.append();
        tail.write_slice(b"discard").expect("discard");
        tail.rollback();
    }
    let receiver = UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).expect("receiver");
    receiver
        .set_read_timeout(Some(Duration::from_secs(1)))
        .expect("receive timeout");
    let plan = Plan::<KeyTag<0>>::new(Config::new(1, bytes, 1).expect("send bounds"));
    let config = {
        use endpoint::config::Config;
        Needs::new()
            .include(plan.claim())
            .expect("claim")
            .apply_to(Config::driver(settings::Datagram::fixed::<16, 2048>()))
            .expect("driver config")
    };
    let settled = Gate::new();
    let observed = Rc::new(Observed::default());
    let mut native = recovery::Teardown::new([Id::fixed::<0>()]);
    Executor((), config)
        .try_run(&mut native, |core, domains, seed| {
            let app = {
                let driver = core.driver();
                let prepared = plan
                    .prepare(driver, routes(seed).0, Epoch::INITIAL, domains)
                    .expect("prepare");
                let sender = Sender {
                    addr: receiver.local_addr().expect("address"),
                    pending: Some(Left(Right(suffix))),
                    observed: observed.clone(),
                    settled: settled.clone(),
                };
                let socket = prepared
                    .bind::<false>(SocketAddr::from((Ipv4Addr::LOCALHOST, 0)), driver)
                    .expect("bind");
                App { socket, sender }
            };
            assert!(
                PROPAGATE
                    .run(core, app, Duration::from_secs(2), |app| {
                        turn::TEST
                            .try_wait(app, &settled, 1)
                            .expect("settlement progress");
                    })
                    .is_ok()
            );
        })
        .expect("domain completion");
    native.verify().expect("endpoint retirement");
    let received = observed.received.take();
    let rejected = observed.rejected.take();
    let mut settled = observed.settlements.take();
    assert!(received.is_empty(), "unexpected receive");
    assert!(rejected.is_none(), "suffix admission");
    assert!(matches!(
        settled.as_slice(),
        [(send::Outcome::Sent(_), Ok(_))]
    ));
    let mut received = [0; 64];
    let (len, _) = receiver.recv_from(&mut received).expect("receive suffix");
    assert_eq!(&received[..len], b"retry-wire");
    let (_, storage) = settled.pop().expect("settlement");
    let storage = storage.expect("settled allocation");
    assert_eq!(storage.as_ptr(), pointer);
    assert_eq!(storage.capacity(), bytes);
    assert_eq!(storage, b"pseudo-prefixretry-wire");
}
