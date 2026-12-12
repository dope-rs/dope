use crate::common::manifold::client::Report;
use dope_core::executor::session::PROPAGATE;
use dope_test::fibers::Reach as _;
pub mod common;

use std::{cell::Cell, rc::Rc, time::Duration};

use dope_core::driver::settings;
use dope_manifold::{
    app::env::Bundle,
    client::{attempt::queue::mailbox::Domain, close::Reason},
    network::{conn::egress::pair::Source, wire::Identity},
    timing::Throughput,
};
use dope_net::tcp::Tcp;
use dope_test::{
    harness::{Executor, GUARD, peer::TcpAcceptor, signals::Gate},
    reclaim::Events,
};
use o3::{
    buffer::{pool, storage},
    depot::capacity,
};

use crate::common::{manifold::client::connect::ports::App, scenario::case::attempt::Attempt};

#[test]
fn deadline_retires_queue() {
    let peer = TcpAcceptor::bind(([127, 0, 0, 1], 0).into()).expect("peer");
    let address = peer.local_addr().expect("address");
    let config = settings::Config::for_profile::<Throughput>();
    let mut reports = Events(Vec::new());
    let audit = Rc::new(Report::default());
    let closed = Gate::new();
    let reason = Rc::new(Cell::new(None));

    Executor((), config)
        .try_run(&mut reports, |core, _: &mut (), seed| {
            let source = &Domain::<Tcp, (), ()>::try_new(capacity::Count::new(1)).expect("mailbox");
            let buffers = pool::Pool::try_new(1, 8).expect("payload pool");
            let body = storage::Shared::try_copy(b"payload").expect("body");
            let mut prefix = buffers.cursor().expect("header slot");
            prefix.try_append(b"h").expect("header bytes").commit();
            let payload = Source::try_new(prefix, body)
                .map_err(|rejected| rejected.into_parts().2)
                .expect("header and body");
            let (engine, attempt) = Attempt::new(address)
                .build::<_, _, Bundle<Tcp, Identity, Throughput>, _>(
                    audit.case(App {
                        pending: Cell::new(Some(payload)),
                        closed: closed.clone(),
                        reason: Rc::clone(&reason),
                    }),
                    source,
                    Identity,
                    core.driver(),
                    common::route(seed),
                )
                .expect("attempt admission");
            PROPAGATE
                .run(core, engine, Duration::from_secs(2), |running| {
                    running.reach(&closed, 1);
                    assert_eq!(reason.get(), Some(Reason::EndpointRetired));
                    let stream = peer.accept_for(GUARD).expect("accept").expect("connected");
                    stream.read_wait(Some(GUARD)).expect("peer deadline");
                    assert_eq!(stream.read(&mut [0]).expect("peer closed"), 0);
                })
                .expect("engine lifecycle");
            let _ = attempt.cancel();
        })
        .expect("native lifecycle");
    assert!(
        reports.0.is_empty(),
        "unexpected native reclaim: {:?}",
        reports.0
    );
    assert!(matches!(audit.values(),
        Ok((faults, [Some(0), Some(1)])) if faults.is_empty()
    ));
}
