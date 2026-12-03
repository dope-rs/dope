use dope_core::{Backend, dope_sys::io::socket::option::Source as _, executor::session::Session};
use dope_test::harness::peer::Error;
use std::net::Shutdown;

use dope::core::driver::route::Id;
use dope::core::driver::route::table::conn::Capacity;
use dope::core::driver::{settings::claim::Needs, storage::Value};
use dope::core::executor::{Build as _, drive};
use dope::manifold::network::connection::event::SendFailure;
use dope::manifold::network::wire::Identity;
use dope::manifold::timing::Balanced;
use dope::net::tcp::Tcp;
use dope_fiber::net::{
    client::Plan,
    error::{
        Write,
        read::{Read, Transmit},
    },
};
use dope_test::{
    harness::{peer::TcpAcceptor, scenario},
    reclaim::Reports,
};

pub mod common;

#[test]
fn reports_send_failure() {
    let listener = TcpAcceptor::bind(([127, 0, 0, 1], 0).into()).expect("listener");
    let addr = listener.local_addr().expect("listener address");
    let plan = Plan::<Tcp, Identity>::new(Capacity::fixed::<1>(), Identity);
    let setup = Needs::from_tree(&plan)
        .and_then(|needs| needs.resolve::<Balanced>())
        .expect("driver configuration");
    let mut reports = Reports::new(setup, [Id::fixed::<0>()]);
    ().run(
        setup,
        Value::new(plan),
        (),
        &mut reports,
        |(), loan, core| {
            let store = loan
                .pinned()
                .get_ref()
                .try_build(core.driver().storage())
                .expect("port");
            {
                let link = store.machine(core.driver()).expect("client installation");
                let handle = store.handle();
                Session::run_for(core, link, scenario::TIMEOUT, |app| {
                    let mut stream = app.drive(handle.connect(addr))?.ok().expect("connect");
                    let peer = listener
                        .accept_for(scenario::TIMEOUT)
                        .expect("accept peer")
                        .expect("connected peer");
                    peer.shutdown(Shutdown::Write).expect("receive EOF");
                    assert!(matches!(app.drive(stream.read())?, Ok(None)));
                    Backend::reset::<Error>(&peer).expect("reset on close");
                    drop(peer);
                    assert!(matches!(
                        app.drive(stream.write_all(b"x"))?,
                        Err(Write::ConnectionFailed { payload: None })
                    ));
                    assert!(matches!(app.drive(stream.read())?,
                        Err(Read::Transmit(Transmit::Io(SendFailure::Queued(error))))
                            if error.is_pipe() || error.is_reset()
                    ));
                    assert!(matches!(app.drive(stream.read())?, Ok(None)));
                    Ok::<_, drive::Error>(())
                })
                .expect("client lifecycle")
                .expect("client progress");
            }
        },
        |native| native.expect("driver lifecycle"),
    );
    assert!(
        reports.events().expect("native reclamation").is_empty(),
        "unexpected reclamation: {reports:?}"
    );
}
