use dope_test::reclaim::Reports;
use rustls::ClientConnection;
pub mod common;

use crate::common::fiber::client::Client;
use crate::common::state::{self, certs::Kind};
use dope::core::driver::{
    route::{Id, table::conn::Capacity},
    settings::claim::Needs,
    storage,
};
use dope::core::executor::{Build as _, session::Session};
use dope::manifold::network::wire::{open, terminal};
use dope::manifold::timing::Balanced;
use dope::net::tcp::Tcp;
use dope_fiber::net::{client::Plan, error::read};
use dope_test::harness::{peer::TcpScript, scenario::TIMEOUT};
use dope_tls::tls::{Tls, endpoint};
use rustls::{AlertDescription, Error};
use std::sync::Arc;

#[test]
fn endpoint_reports_cause() {
    for kind in [Kind::Raw, Kind::X509] {
        let (client, _) = kind.configs().expect("client config");
        TcpScript::with(move |stream| kind.serve(stream), |server| {
        let addr = server.addr();
        let end = endpoint::Config::from((Arc::new(client), state::name()));
        let plan =
            Plan::<Tcp, Tls<ClientConnection>>::try_new(Capacity::fixed::<1>()).expect("client plan");
        let config = Needs::from_tree(&plan).expect("client needs").resolve::<Balanced>().expect("client configuration");
        let mut reports = Reports::<_>::new(config, [Id::fixed::<0>()]);
        ().run(config.with_queues(state::QUEUES), storage::Value::new(plan), (), &mut reports, |(), loan, core| {
                let plan = loan.pinned().get_ref();
                let Ok(wire) = plan.wire_domain().bind(end);
                let store = plan.try_build(core.driver().storage()).expect("client storage");
                let handle = store.handle();
                let machine = store.machine_in(wire, core.driver()).expect("TLS machine");
                let result = Session::run_for(core, Client { machine }, TIMEOUT, |app| {
                        let result = app.drive(dope_fiber::fiber!('_ => async move {
                            let opened = handle.connect(addr).await;
                            assert!(opened.is_ok(), "client connection: {:?}", opened.as_ref().err().map(|cause| cause.map_ref(open::Error::cause)));
                            let mut stream = opened.ok().expect("connected client");
                            let cause = stream.read().await.err()
                                .expect("rejected certificate cannot publish a connection read");
                            assert!(matches!(
                                cause.map_ref(terminal::Error::causes),
                                read::Read::Wire((dope_tls::Error::Tls(error), None)) if *error == kind.error()
                            ), "certificate rejection must drain its terminal alert: {:?}", cause.map_ref(terminal::Error::causes));
                        }));
                        assert!(result.is_ok(), "TLS failure observation must finish within the bounded driver scope");
                });
                assert!(result.is_ok(), "TLS machine must retire all connection owners");
            }, |native| native.expect("TLS route must finish cleanly"));
        assert!(
            reports.events().expect("valid native retirement").is_empty(),
            "unexpected native retirement: {reports:?}"
        );
        let cause = server.finish().expect("peer joined").expect("certificate peer");
        let expected = match kind {
            Kind::Raw => AlertDescription::AccessDenied,
            Kind::X509 => AlertDescription::UnknownCA,
        };
        assert_eq!(cause, Error::AlertReceived(expected));
    }).expect("certificate peer started");
    }
}
