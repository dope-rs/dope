use dope::core::executor::session::PROPAGATE;
use dope_test::fibers::Reach as _;
use dope_test::harness::{peer::TcpScript, scenario, signals::Gate};

pub mod common;
use common::First;

use std::num::NonZero;

use dope::core::driver::route::table::conn::Capacity;
use dope::core::executor::drive;
use dope::manifold::network::wire::domain;
use dope::net::tcp::Tcp;
use dope_fiber::net::{
    client::Plan,
    error::read::{Edge, Local, Read},
    read::Config,
};
use o3::buffer::write::consume::Consume as _;

use crate::common::network::rounds::client::{
    Runtime,
    fault::{
        Error,
        capacity::*,
        read::{Context, Wire},
    },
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
            let Runtime(executor, mut reports) = Runtime::try_new(&plan).expect("client runtime");
            executor
                .try_run(&mut reports, move |core, _: &mut (), seed| {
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
                                First::key(seed),
                            )
                            .expect("capacity connector must be constructed");
                        let driven = PROPAGATE
                            .run(
                                core,
                                port,
                                scenario::TIMEOUT,
                                |app| -> Result<(), drive::Error> {
                                    let opened = app.drive((), store.connect(addr))?;
                                    let mut io =
                                        (opened).ok().expect("capacity connection must succeed");
                                    app.reach(&seen, 1);
                                    let mut bytes = 0;
                                    let error =
                                        loop {
                                            match app.drive((), io.read())? {
                                                Ok(lease) => bytes += lease
                                                    .expect(
                                                        "wire failure must not collapse into close",
                                                    )
                                                    .remaining(),
                                                Err(error) => break error,
                                            }
                                        };
                                    let closed = app.drive((), io.read())?;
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
                })
                .expect("driver lifecycle");
            reports.assert_empty();
        },
    )
    .expect("capacity server must start");
}
