pub mod common;

use std::{cell::Cell, num::NonZero};

use common::{
    storage::replies::{position, support},
};
use dope::core::driver::route::{Id, KeyTag};
use dope::core::driver::route::table::conn::Capacity;
use dope::core::io::socket;
use dope::manifold::app::Host;
use dope::manifold::app::env::Bundle;
use dope::manifold::client::attempt::{StreamTarget, queue};
use dope::manifold::client::conn;
use dope::manifold::client::conn::engine;
use dope::manifold::timing::Balanced;
use dope::net::tcp::Tcp;
use dope::manifold::network::wire::{Identity, domain};
use dope::runtime::executor::session::Completion;
use dope_fiber::reply::{
    self, layout,
    recv::Accepted,
};
use dope_test::{
    fibers,
    harness::{observe::Trace, peer::TcpScript, scenario, signals::Gate},
    reclaim::Reports,
};
use o3::{base::cell::region, depot::capacity};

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
            dope_test::scope::Driver::new(setup).run(
                (),
                dope_test::scope::Run::new(|_, mut session| {
                    let source = queue::Source::<Tcp, KeyTag<0>>::try_new(
                        capacity::Count::new(2),
                        &mut session.driver().storage,
                    )
                    .expect("attempt source");
                    let attempts = std::array::from_fn::<_, 2, _>(|_| {
                        source
                            .try_reserve()
                            .expect("attempt")
                            .start(StreamTarget::new(server.addr(), socket::option::Set::EMPTY))
                    });
                    let connector = engine::Machine::<_, _, _, Bundle<Tcp, Identity, Balanced>>::try_new(
                        position::Session {
                                                    check: check_reply_position,
                                                    connected: &connected,
                                                    checked: &checked,
                                                    errors: &errors,
                                                },
                        &source,
                        Capacity::fixed::<2>(),
                        Default::default(),
                        domain::Local::new(Identity),
                        &mut session.driver(),
                    ).expect("client machine");
                    session.with_quiesce(
                        &mut finish,
                        Host::new(connector),
                        scenario::TIMEOUT,
                        |mut app| {
                            assert_eq!(
                                fibers::TEST
                                    .try_wait(&mut app, &connected, 2)
                                    .expect("connection progress"),
                                fibers::Wait::Reached,
                            );
                            assert!(checked.get(), "second connection checked");
                        },
                    ).expect("client teardown");
                    for attempt in attempts {
                        attempt.cancel();
                    }
                }),
                |event| reports.push(event),
                |result| { result.as_ref().map_err(|error| error.cause()).expect("driver lifecycle"); },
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

fn check_reply_position<'d>(
    conn: conn::Id<'d, KeyTag<0>>,
    token: &mut region::Token<region::Identity<'d>>,
) {
    assert_eq!(conn.index().into_usize(), 1);
    for lanes in [1, 2] {
        let layout = support::layout(lanes, lanes, [[lanes; 3], [1; 3]]).expect("reply layout");
        let arena = reply::Storage::<()>::try_new(layout, token.proof()).expect("reply storage")
            .try_arena::<(), ()>().expect("reply arena");
        match arena.try_lane(reply::LaneIndex::from_conn(conn.lane())) {
            Err(error) => {
                assert_eq!(lanes, 1);
                assert_eq!(error, reply::Error::Lane {
                    index: reply::LaneIndex::new::<1>(),
                    capacity: NonZero::<u32>::MIN,
                });
            }
            Ok(lane) => {
                assert_eq!(lanes, 2);
                lane.activate(token);
                let response = lane.register(token, Accepted::Payload, ()).expect("reply");
                assert_eq!(lane.depth(token).get(), 1);
                assert_eq!(arena.try_lane(reply::LaneIndex::ZERO).expect("first lane")
                    .depth(token).get(), 0);
                response.retire();
            }
        }
    }
}
