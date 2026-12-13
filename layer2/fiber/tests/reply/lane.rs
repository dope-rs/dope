use dope::core::{driver::settings::Config, executor::session::PROPAGATE};
use dope_test::turn::Reach as _;
use crate::common::First;

use std::{array, cell::Cell};

use crate::common::storage::replies::position;
use dope::core::driver::route::table::conn::Capacity;
use dope::core::driver::route::{Id, KeyTag, lease};
use dope::core::io::socket::option;
use dope::manifold::app::env::Bundle;
use dope::manifold::client::attempt::{StreamTarget, queue::mailbox::Domain};
use dope::manifold::client::{conn::engine, side};
use dope::manifold::network::wire::Identity;
use dope::manifold::service::bindings::failures;
use dope::manifold::timing::Balanced;
use dope::net::tcp::Tcp;
use dope_test::harness::Executor;
use dope_test::harness::{observe::Trace, peer::TcpScript, scenario, signals::Gate};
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
            let setup = Config::for_profile::<Balanced>();
            Executor::audit(setup, [Id::fixed::<0>()], |session, _: &mut (), seed| {
                let errors = Trace::new();
                let source = Domain::<Tcp, (), (), KeyTag<0>>::try_new(capacity::Count::new(2))
                    .expect("attempt source");
                let attempts = array::from_fn::<_, 2, _>(|_| {
                    source.try_reserve().expect("attempt").start(
                        (),
                        StreamTarget::new(&server.addr(), option::Set::EMPTY),
                        None,
                    )
                });
                let (pending, key) = First::route(seed).split();
                let pending = Cell::new(Some(pending));
                let (route, _) = lease::Claim::new(key);
                let client = engine::Machine::<
                    engine::Bundle<_, _, _, Bundle<Tcp, Identity, Balanced>>,
                >::prepare(
                    Identity,
                    (
                        (),
                        failures::Root,
                        position::Session {
                            connected: &ready,
                            pending: &pending,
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
                    route,
                    session.driver(),
                )
                .expect("client machine");
                PROPAGATE
                    .run(session, client, scenario::TIMEOUT, |app| {
                        app.reach(&ready, 2);
                        assert!(pending.take().is_none(), "second connection checked");
                    })
                    .expect("client teardown");
                for attempt in attempts {
                    let _ = attempt.cancel();
                }
                let faults = errors.values().expect("client observations");
                assert!(faults.is_empty(), "{faults:?}");
            });
            server.finish().expect("connected peers");
        },
    )
    .expect("peer worker");
}
