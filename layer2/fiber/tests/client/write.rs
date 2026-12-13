use crate::common::poll::Probe as _;
use dope_fiber::session::Drive as _;
use std::{net::Shutdown, time::Duration};

use dope::{
    core::{
        driver::route::{Id, table::conn::Capacity},
        executor::{drive, session::PROPAGATE},
    },
    manifold::network::wire::Identity,
    net::tcp::Tcp,
};
use dope_fiber::net::client::Plan;
use dope_test::{
    harness::{Executor, peer::TcpScript, scenario},
    turn,
};

use crate::common::First;
use crate::common::network::rounds::{
    CopyTo as _,
    client::{MAX_CONN, Runtime as _},
};

#[test]
fn keeps_following_writes() {
    for (eof, expected) in [(false, b"keptoldnew".as_slice()), (true, b"firstsecond")] {
        TcpScript::with(
            move |stream| {
                if eof {
                    stream.write_all(b"tail").expect("tail");
                    stream.shutdown(Shutdown::Write).expect("half close");
                } else {
                    stream.read_wait(Some(Duration::from_secs(2))).expect("read timeout");
                }
                let mut bytes = [0; 11];
                let received = &mut bytes[..expected.len()];
                stream.read_exact(received).expect("following writes");
                assert_eq!(received, expected);
            },
            |server| {
                let plan = Plan::<Tcp, Identity>::new(Capacity::fixed::<MAX_CONN>(), Identity);
                let setup = plan.try_config().expect("client config");
                Executor::audit(setup, [Id::fixed::<0>()], |core, _: &mut (), seed| {
                    let port = plan.try_build(core.driver().storage()).expect("port");
                    let link = port.machine_in(Identity, core.driver(), First::key(seed)).expect("machine");
                    PROPAGATE
                        .run(core, link, scenario::TIMEOUT, |app| {
                            let mut io = app.drive((), port.connect(server.addr()))?.ok().expect("connect");
                            let writes = dope_fiber::fiber!('_ => async move {
                                if eof {
                                    let mut tail = Vec::new();
                                    while let Some(mut chunk) = io.read().await.ok().expect("tail") {
                                        chunk.try_copy_to(&mut tail, usize::MAX).expect("consume tail");
                                    }
                                    assert_eq!(tail, b"tail");
                                    assert!(matches!(io.read().await, Ok(None)));
                                    io.write_all(b"first").await?;
                                    io.write_all(b"second").await
                                } else {
                                    let output = turn::TEST.poll_once(io.write_all(b"discarded")).await;
                                    assert!(output.is_none());
                                    io.write_all(b"kept").await?;
                                    io.write_all(b"old").await?;
                                    io.write_all(b"new").await
                                }
                            });
                            assert!(app.drive((), writes)?.is_ok(), "following writes");
                            Ok::<_, drive::Error>(())
                        })
                        .expect("client teardown")
                        .expect("progress");
                    server.finish().expect("peer completion");
                });
            },
        )
        .expect("write server");
    }
}
