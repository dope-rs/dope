use dope::core::driver::{settings::claim::Needs, storage::Value};
use dope::core::executor::{Build as _, session::Session};
use dope_test::harness::{peer::TcpScript, scenario, signals::Gate};

pub mod common;

use std::num::NonZero;

use dope::core::driver::route::Id;
use dope::core::driver::route::table::conn::Capacity;
use dope::core::executor::drive;
use dope::manifold::network::wire::domain;
use dope::manifold::timing::Balanced;
use dope::net::tcp::Tcp;
use dope_fiber::net::{
    client::Plan,
    error::read::{Edge, Local, Read},
    read::Config,
};
use dope_test::{fibers, reclaim::Reports};
use o3::buffer::Source as _;

use crate::common::network::rounds::client::fault::{
    Error,
    capacity::*,
    read::{Context, Wire},
};

#[test]
fn retains_both_failures() {
    let seen = Gate::new();
    TcpScript::with(
        |stream| {
            let data = vec![b'p'; TERMINAL_AFTER_BUFFER_CAP];
            stream
                .write_all(&data)
                .expect("capacity payload must be written");
        },
        |server| {
            let addr = server.addr();

            let plan = Plan::<Tcp, Wire<State>>::new(Capacity::fixed::<1>(), ())
                .with_receive(Config {
                    slots: NonZero::new(256).expect("receive slots"),
                    chunks: NonZero::new(256).expect("receive chunks"),
                    bytes: NonZero::new(BUFFER_CAP as u32).expect("receive bytes"),
                })
                .expect("receive plan");
            let runtime = Needs::from_tree(&plan)
                .and_then(|needs| needs.resolve::<Balanced>())
                .expect("runtime configuration");
            let mut reports = Reports::<_>::new(runtime, [Id::fixed::<0>()]);

            ().run(
                runtime,
                Value::new(plan),
                (),
                &mut reports,
                |(), loan, core| {
                    let plan = loan.pinned().get_ref();
                    let store = plan
                        .try_build(core.driver().storage())
                        .expect("client port storage");
                    {
                        let port = store
                            .machine_in(
                                domain::Local::new(Context::<State> {
                                    cause: "domain-borrowed terminal failure",
                                    binding: seen.clone(),
                                }),
                                core.driver(),
                            )
                            .expect("capacity connector must be constructed");
                        let conn = store.handle();
                        let driven = Session::run_for(
                            core,
                            port,
                            scenario::TIMEOUT,
                            |app| -> Result<(), drive::Error> {
                                let opened = app.drive(conn.connect(addr))?;
                                let mut io =
                                    (opened).ok().expect("capacity connection must succeed");
                                fibers::TEST
                                    .try_wait(app, &seen, 1)
                                    .expect("bounded progress");
                                let mut bytes = 0;
                                let error = loop {
                                    match app.drive(io.read())? {
                                        Ok(lease) => {
                                            bytes += lease
                                                .expect("wire failure must not collapse into close")
                                                .remaining()
                                        }
                                        Err(error) => break error,
                                    }
                                };
                                let closed = app.drive(io.read())?;
                                assert!(bytes <= BUFFER_CAP);
                                assert!(matches!(error,
                                    Read::LocalThenEdge {
                                        local: Local::BufferedBytesTooLarge {
                                            actual,
                                            maximum,
                                        },
                                        edge: Edge::Wire(error),
                                    } if actual.get() == TERMINAL_AFTER_BUFFER_CAP as u64
                                        && maximum.get() == BUFFER_CAP as u64
                                        && matches!(error.causes(), (Error::Protocol(
                                            "domain-borrowed terminal failure"
                                        ), None))
                                ));
                                assert!(
                                    matches!(closed, Ok(None)),
                                    "both failure causes must be emitted together once"
                                );
                                Ok(())
                            },
                        )
                        .expect("capacity test application must finish");
                        driven.expect("capacity fiber stalled");
                    }

                    server.finish().expect("capacity server must finish");
                },
                |result| result.expect("driver lifecycle"),
            );
            assert!(
                reports
                    .events()
                    .expect("reclamation observations")
                    .is_empty(),
                "unexpected reclaimed operations: {reports:?}"
            );
        },
    )
    .expect("capacity server must start");
}
