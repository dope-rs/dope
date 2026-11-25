use std::net::Shutdown;

use dope::core::driver::route::Id;
use dope::core::driver::route::table::conn::Capacity;
use dope::manifold::app::Host;
use dope::manifold::timing::Balanced;
use dope::manifold::network::connection::event::SendFailure;
use dope::net::tcp::Tcp;
use dope::manifold::network::wire::Identity;
use dope::runtime::executor::drive;
use dope::runtime::executor::session::Completion;
use dope_fiber::{
    BlockOn as _,
    net::{
        client::Plan,
        error::{
            Write,
            read::{Read, Transmit},
        },
    },
};
use dope_test::{
    harness::{
        peer::{Peer, TcpAcceptor},
        scenario,
    },
    reclaim::Reports,
};

pub mod common;

use common::{ runtime};

#[test]
fn reports_send_failure() {
    let listener = TcpAcceptor::bind(([127, 0, 0, 1], 0).into()).expect("listener");
    let addr = listener.local_addr().expect("listener address");
    let plan = Plan::<Tcp, Identity>::new(Capacity::fixed::<1>(), Identity);
    let setup = dope::core::driver::settings::claim::Needs::from_tree(&plan)
        .and_then(|needs| needs.resolve::<Balanced>())
        .expect("driver configuration");
    let mut reports = Reports::new(setup, [Id::fixed::<0>()]);
    dope_test::scope::Driver::new(setup).run(
        dope::core::driver::storage::Value::new(plan),
        dope_test::scope::Run::new(|loan, mut sess| {
            let mut finish = Completion::new();
            let store = loan
                .pinned()
                .get_ref()
                .try_build(sess.driver().storage)
                .expect("port");
            {
                let link = store
                    .machine(&mut sess.driver())
                    .expect("client installation");
                let handle = store.handle();
                sess.with_quiesce(
                    &mut finish,
                    Host::new(link),
                    scenario::TIMEOUT,
                    |mut app| {
                        let mut stream = app.block_on(handle.connect(addr))?.ok().expect("connect");
                        let peer = listener
                            .accept_for(scenario::TIMEOUT)
                            .expect("accept peer")
                            .expect("connected peer");
                        peer.shutdown(Shutdown::Write).expect("receive EOF");
                        assert!(matches!(app.block_on(stream.read())?, Ok(None)));
                        Peer::try_reset(&peer).expect("reset on close");
                        drop(peer);
                        assert!(matches!(
                            app.block_on(stream.write_all(b"x"))?,
                            Err(Write::ConnectionFailed { payload: None })
                        ));
                        assert!(matches!(app.block_on(stream.read())?,
                            Err(Read::Transmit(Transmit::Io(SendFailure::Queued(error))))
                                if error.is_pipe() || error.is_reset()
                        ));
                        assert!(matches!(app.block_on(stream.read())?, Ok(None)));
                        Ok::<_, drive::Error>(())
                    },
                )
                .expect("client lifecycle")
                .expect("client progress");
            }
        }),
        |event| reports.push(event),
        runtime::check_scope,
    );
    assert!(
        reports.events().expect("native reclamation").is_empty(),
        "unexpected reclamation: {reports:?}"
    );
}
