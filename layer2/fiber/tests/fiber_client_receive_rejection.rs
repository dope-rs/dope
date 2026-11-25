use dope::core::driver::route::Id;
use dope::core::driver::route::table::conn::Capacity;
use dope::manifold::app::Host;
use dope::manifold::timing::Balanced;
use dope::manifold::network::connection::event::ParkError;
use dope::net::tcp::Tcp;
use dope::manifold::network::wire::domain;
use dope::runtime::executor::drive;
use dope::runtime::executor::session::Completion;
use dope_fiber::{
    BlockOn as _,
    net::{client::Plan, error::read::Read},
};
use dope_test::{
    fibers,
    harness::{peer::TcpAcceptor, scenario, signals::Progress as _},
    reclaim::Reports,
};
use o3::depot::queue::tagged::entry;

pub mod common;

use common::network::rounds::client::fault::park::{State, Wire};

#[test]
fn keeps_receive_rejection() {
    let listener = TcpAcceptor::bind(([127, 0, 0, 1], 0).into()).expect("listener");
    let addr = listener.local_addr().expect("listener address");
    let state = State::default();
    let plan = Plan::<Tcp, Wire>::new(Capacity::fixed::<1>(), ());
    let setup = dope::core::driver::settings::claim::Needs::from_tree(&plan)
        .and_then(|needs| needs.resolve::<Balanced>())
        .expect("driver configuration");
    let mut reports = Reports::new(setup, [Id::fixed::<0>()]);
    dope_test::scope::Driver::new(setup).run(
        dope::core::driver::storage::Value::new(plan),
        dope_test::scope::Run::new(|loan, mut scope| {
            let mut finish = Completion::new();
            let port = loan
                .pinned()
                .get_ref()
                .try_build(scope.driver().storage)
                .expect("port");
            {
                let machine = port
                    .machine_in(domain::Local::new(&state), &mut scope.driver())
                    .expect("machine construction");
                let peer = scope
                    .with_quiesce(
                        &mut finish,
                        Host::new(machine),
                        scenario::TIMEOUT,
                        |mut app| {
                            let mut io = app
                                .block_on(port.handle().connect(addr))?
                                .ok()
                                .expect("connect");
                            let peer = listener
                                .accept_for(scenario::TIMEOUT)
                                .expect("accept")
                                .expect("connected peer");
                            peer.set_nodelay(true).expect("peer nodelay");
                            peer.read_wait(Some(scenario::TIMEOUT))
                                .expect("peer read timeout");
                            peer.write_wait(Some(scenario::TIMEOUT))
                                .expect("peer write timeout");
                            peer.write_all(b"p").expect("prefix");
                            assert_eq!(
                                fibers::TEST
                                    .try_wait(&mut app, &state.received.handle(), 1)
                                    .expect("receive prefix"),
                                fibers::Wait::Reached
                            );
                            peer.write_all(b"r").expect("registration input");
                            assert_eq!(
                                fibers::TEST
                                    .try_wait(&mut app, &state.rejected.handle(), 1)
                                    .expect("register rejection"),
                                fibers::Wait::Reached
                            );
                            let prefix = app
                                .block_on(io.read())?
                                .ok()
                                .flatten()
                                .expect("buffered prefix");
                            assert_eq!(prefix.as_ref(), b"p");
                            drop(prefix);
                            assert!(matches!(
                                app.block_on(io.read())?,
                                Err(Read::Receive(ParkError::Register(
                                    entry::Error::Index { index: 1, capacity }
                                ))) if capacity == Capacity::fixed::<1>()
                            ));
                            assert!(matches!(app.block_on(io.read())?, Ok(None)));
                            Ok::<_, drive::Error>(peer)
                        },
                    )
                    .expect("quiescence")
                    .expect("fiber completion");
                assert_eq!(peer.read(&mut [0]).expect("closed peer"), 0);
            }
        }),
        |event| reports.push(event),
        |result| {
            result
                .as_ref()
                .map_err(|error| error.cause())
                .expect("driver lifecycle");
        },
    );
    assert!(reports.events().expect("native reports").is_empty());
    assert_eq!(
        state.released.handle().hits(),
        0,
        "no committed reservation"
    );
    assert!(state.cancelled.get().is_none_or(|slot| slot == 0));
}
