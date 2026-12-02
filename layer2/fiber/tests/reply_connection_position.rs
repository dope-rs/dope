pub mod common;

use std::cell::Cell;

use common::storage::replies::position;
use dope::core::driver::route::table::conn::Capacity;
use dope::core::driver::route::{Id, KeyTag};
use dope::core::io::socket;
use dope::core::{driver::life::creation, executor::session::Completion};
use dope::manifold::app::env::Bundle;
use dope::manifold::client::attempt::{StreamTarget, queue::mailbox::Domain};
use dope::manifold::client::{conn::engine, side};
use dope::manifold::network::wire::Identity;
use dope::manifold::service::bindings::failures;
use dope::manifold::timing::Balanced;
use dope::net::tcp::Tcp;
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
            let connected = Gate::new();
            let checked = Cell::new(false);
            let errors = Trace::new();
            let mut finish = Completion::new();
            let setup = dope::core::driver::settings::Config::for_profile::<Balanced>();
            let mut reports = Reports::new(setup, [Id::fixed::<0>()]);
            creation::try_run(
                setup,
                (),
                (),
                |(), _, session| {
                    let source = Domain::<Tcp, (), (), KeyTag<0>>::try_new(
                        capacity::Count::new(2),
                        &mut session.driver().storage(),
                    )
                    .expect("attempt source");
                    let attempts = std::array::from_fn::<_, 2, _>(|_| {
                        source.try_reserve().expect("attempt").start(
                            (),
                            StreamTarget::new(&server.addr(), socket::option::Set::EMPTY),
                        )
                    });
                    let connector =
                        engine::Machine::<_, _, _, Bundle<Tcp, Identity, Balanced>>::prepare(
                            Identity,
                            (),
                            failures::Root,
                            position::Session {
                                connected: &connected,
                                checked: &checked,
                                errors: &errors,
                            },
                            &source,
                            side::Disabled,
                            side::Capacities::standard(Capacity::fixed::<2>()),
                            Default::default(),
                            None,
                            session.driver(),
                        )
                        .expect("client machine");
                    session
                        .with_quiesce(&mut finish, connector, scenario::TIMEOUT, |app| {
                            assert_eq!(
                                fibers::TEST
                                    .try_wait(app, &connected, 2)
                                    .expect("connection progress"),
                                fibers::Wait::Reached,
                            );
                            assert!(checked.get(), "second connection checked");
                        })
                        .expect("client teardown");
                    for attempt in attempts {
                        let _ = attempt.cancel();
                    }
                },
                &mut reports,
                |result| {
                    result
                        .as_ref()
                        .map_err(creation::Error::cause)
                        .expect("driver lifecycle");
                },
            );
            assert!(errors.values().expect("client observations").is_empty());
            assert!(
                reports.events().expect("native reclamation").is_empty(),
                "unexpected reclaimed operations: {reports:?}"
            );
            server.finish().expect("connected peers");
        },
    )
    .expect("peer worker");
}
