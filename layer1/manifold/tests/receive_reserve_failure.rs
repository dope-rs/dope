use dope_core::executor::{self, session::PROPAGATE};
use dope_manifold::network::listener::native::Fixed;
use dope_test::fibers::Reach as _;
pub mod common;

use std::time::Duration;

use common::{
    manifold::listener::trace::One,
    requests::{App, State, Wire},
};
use dope_core::driver::{
    route::{FrameworkTag, KeyTag, Tag, kind},
    settings::claim,
};
use dope_manifold::network::wire::domain;
use dope_manifold::{
    app::{env::Bundle, receive},
    network::listener::{self, handler::Application, topology::Layout},
    timing::Throughput,
};
use dope_net::tcp::Tcp;
use dope_runtime::random::HashState;
use dope_test::harness::Executor;
use dope_test::{harness::peer::Peer, reclaim::Reports};

#[test]
fn batched_keeps_cause() {
    keeps_cause::<receive::Delivery<receive::Borrowed, false, false>>();
}

#[test]
fn scoped_keeps_cause() {
    keeps_cause::<receive::Delivery<receive::Scoped, false, false>>();
}

fn keeps_cause<I: receive::Mode<Wire>>()
where
    for<'d> App<'d, I>:
        Application<'d, 'd, KeyTag<0>, Wire = Wire, Input = I, Native = Fixed, Peer = ()>,
    for<'watch, 'd> listener::Listener<'watch, 'd, 'd, KeyTag<0>, App<'d, I>, Bundle<Tcp, Wire, Throughput>>:
        executor::raw::App<'d>,
{
    let config = One::config();
    let layout = Layout::<KeyTag<0>, I>::new(config.connections);
    let runtime = claim::Needs::from_tree(&layout)
        .expect("driver needs")
        .resolve::<Throughput>()
        .expect("driver layout");
    for retry in [false, true] {
        let state = State::new(retry);
        let mut reports = Reports::new(runtime, [<FrameworkTag<kind::Any> as Tag>::ROUTE]);
        Executor((), runtime)
            .try_run(&mut reports, |scope, domains, seed| {
                let hash = HashState::new(scope.driver(), listener::Domain::DEFAULT);
                {
                    let install =
                        listener::Install::<KeyTag<0>, Bundle<Tcp, Wire, Throughput>, _>::new(
                            config,
                            domain::Local::new(&state),
                        );
                    let app = App::<I>::new(&state);
                    let watch = listener::Watch::new();
                    let prepared = install
                        .prepare::<_, _, _>(hash, scope.driver(), common::route(seed))
                        .expect("install listener");
                    let listener = prepared
                        .build(app, &watch, scope.driver(), domains)
                        .expect("install listener");

                    let addr = listener.local_addr();
                    let result = PROPAGATE.run(scope, listener, Duration::from_secs(2), |app| {
                        let peer = Peer::at(addr).try_connect().expect("connect peer");
                        peer.write_all(b"failure").expect("write receive");
                        app.reach(&state.closed, 1);
                    });
                    assert!(result.is_ok(), "finish failed receive");
                };
                state.check();
            })
            .expect("native lifecycle");
        reports.closed().expect("retired descriptors");
    }
}
