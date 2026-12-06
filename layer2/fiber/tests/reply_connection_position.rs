use dope::core::{driver::settings::Config, executor::session::PROPAGATE};
pub mod common;

use std::{array, cell::Cell};

use common::storage::replies::position;
use dope::core::driver::route::table::conn::Capacity;
use dope::core::driver::route::{Id, KeyTag};
use dope::core::io::socket::option;
use dope::manifold::app::env::Bundle;
use dope::manifold::client::attempt::{StreamTarget, queue::mailbox::Domain};
use dope::manifold::client::{conn::engine, side};
use dope::manifold::network::wire::Identity;
use dope::manifold::service::bindings::failures;
use dope::manifold::timing::Balanced;
use dope::net::tcp::Tcp;
use dope_test::harness::Executor;
use dope_test::{
    fibers,
    harness::{observe::Trace, peer::TcpScript, scenario, signals::Gate},
    reclaim::Reports,
};
use o3::depot::capacity;

#[test]
fn connection_selects_lane() {
    TcpScript::with_many::<2, _>(
        |streams| {
            for stream in streams {
                let mut byte = [0];
                assert_eq!(stream.read(&mut byte).expect("connection EOF"), 0);
            }
        },
        |server| {
            let ready = Gate::new();
            let checked = Cell::new(false);
            let setup = Config::for_profile::<Balanced>();
            let mut reports = Reports::new(setup, [Id::fixed::<0>()]);
            Executor((), setup)
                .try_run(&mut reports, |session| {
                    let errors = Trace::new();
                    let source = Domain::<Tcp, (), (), KeyTag<0>>::try_new(
                        capacity::Count::new(2),
                        &mut session.driver().storage(),
                    )
                    .expect("attempt source");
                    let attempts = array::from_fn::<_, 2, _>(|_| {
                        source
                            .try_reserve()
                            .expect("attempt")
                            .start((), StreamTarget::new(&server.addr(), option::Set::EMPTY))
                    });
                    let client =
                        engine::Machine::<_, _, _, Bundle<Tcp, Identity, Balanced>>::prepare(
                            Identity,
                            (
                                (),
                                failures::Root,
                                position::Session {
                                    connected: &ready,
                                    checked: &checked,
                                    errors: &errors,
                                },
                            ),
                            &source,
                            side::Disabled,
                            (
                                side::Capacities::standard(Capacity::fixed::<2>()),
                                Default::default(),
                                None,
                            ),
                            session.driver(),
                        )
                        .expect("client machine");
                    PROPAGATE
                        .run_for(session, client, scenario::TIMEOUT, |app| {
                            fibers::TEST
                                .try_wait(app, &ready, 2)
                                .expect("connection progress");
                            assert!(checked.get(), "second connection checked");
                        })
                        .expect("client teardown");
                    for attempt in attempts {
                        let _ = attempt.cancel();
                    }
                    let faults = errors.values().expect("client observations");
                    assert!(faults.is_empty(), "{faults:?}");
                })
                .expect("driver lifecycle");
            reports.assert_empty();
            server.finish().expect("connected peers");
        },
    )
    .expect("peer worker");
}
