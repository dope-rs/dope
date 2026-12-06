use dope::core::driver::route::Id;
use dope::core::driver::route::table::conn::Capacity;
use dope::core::driver::settings::claim::Needs;
use dope::core::executor::{Build as _, drive, session::PROPAGATE};
use dope::manifold::network::conn::event::ParkError;
use dope::manifold::network::wire::domain;
use dope::manifold::timing::Balanced;
use dope::net::tcp::Tcp;
use dope_fiber::net::{client::Plan, error::read::Read};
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
    let setup = Needs::from_tree(&plan)
        .and_then(|needs| needs.resolve::<Balanced>())
        .expect("driver configuration");
    let mut reports = Reports::new(setup, [Id::fixed::<0>()]);
    ().run(
        setup,
        (),
        plan,
        &mut reports,
        |plan, _, core| {
            let port = plan.try_build(core.driver().storage()).expect("port");
            {
                let machine = port
                    .machine_in(domain::Local::new(&state), core.driver())
                    .expect("machine construction");
                let peer = PROPAGATE
                    .run_for(core, machine, scenario::TIMEOUT, |app| {
                        let mut io = app
                            .drive(port.handle().connect(addr))?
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
                        fibers::TEST
                            .try_wait(app, &state.received.handle(), 1)
                            .expect("receive prefix");
                        peer.write_all(b"r").expect("registration input");
                        fibers::TEST
                            .try_wait(app, &state.rejected.handle(), 1)
                            .expect("register rejection");
                        let prefix = app
                            .drive(io.read())?
                            .ok()
                            .flatten()
                            .expect("buffered prefix");
                        assert_eq!(prefix.as_ref(), b"p");
                        drop(prefix);
                        assert!(matches!(
                            app.drive( io.read())?,
                            Err(Read::Receive(ParkError::Register(
                                entry::Error::Index { index: 1, capacity }
                            ))) if capacity == Capacity::fixed::<1>()
                        ));
                        assert!(matches!(app.drive(io.read())?, Ok(None)));
                        Ok::<_, drive::Error>(peer)
                    })
                    .expect("quiescence")
                    .expect("fiber completion");
                assert_eq!(peer.read(&mut [0]).expect("closed peer"), 0);
            }
        },
        |result| result.expect("driver lifecycle"),
    );
    reports.assert_empty();
    assert_eq!(
        state.released.handle().hits(),
        0,
        "no committed reservation"
    );
    assert!(state.cancelled.get().is_none_or(|slot| slot == 0));
}
