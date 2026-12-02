use std::{io::Write as _, sync::Arc};

use dope::core::{
    driver::{
        life::creation,
        route::{Id, KeyTag, table::conn::Capacity},
        settings::claim::Needs,
    },
    io::transfer::Length as _,
};
use dope::manifold::{
    network::wire::{open, terminal},
    timing::Balanced,
};
use dope::net::tcp::Tcp;
use dope_fiber::net::{client, client::Machine, error::read};
use dope_test::{
    harness::{peer::AcceptScript, scenario::TIMEOUT},
    reclaim::Reports,
};
use dope_tls::tls::{self, Tls, endpoint, roles};
use o3::buffer::write::consume::Consume as _;
use rustls::{AlertDescription, HandshakeKind, ServerConfig};

use crate::common::{native, state};

pub const KEY_SEED: [u8; 32] = [0x5a; 32];
pub const PING: &[u8] = b"ping";
pub const PONG: &[u8] = b"pong";
pub const ACK: &[u8] = b"ack";

#[pin_project::pin_project]
#[derive(dope::Application)]
#[dispatcher(driver = 'd)]
pub struct Client<'scope, 'w, 'd: 'w> {
    #[pin]
    #[app]
    pub machine: Machine<'scope, 'w, 'd, KeyTag<0>, Tcp, tls::Tls<roles::Client>>,
}

pub fn sessions<const N: usize>(
    server: ServerConfig,
    plans: [(tls::client::Plan, Option<HandshakeKind>); N],
    alpn: Option<&'static [u8]>,
) {
    let server = Arc::new(server);
    let kinds = plans.each_ref().map(|(_, kind)| *kind);
    AcceptScript::with(
        move |accept| {
            for expected in kinds {
                let socket = accept.accept().map_err(native::Error::Peer)?;
                let mut tls = rustls::ServerConnection::new(Arc::clone(&server))
                    .map(rustls::Connection::Server)
                    .expect("native server");
                let mut failure = None;
                while tls.is_handshaking() {
                    native::write(&mut tls, &socket)?;
                    match native::read(&mut tls, &socket) {
                        Ok(()) => {}
                        Err(native::Error::Tls(cause)) => {
                            failure = Some(cause);
                            break;
                        }
                        Err(error) => return Err(error),
                    }
                }
                if let Some(expected) = expected {
                    assert!(failure.is_none(), "handshake failure: {failure:?}");
                    assert_eq!(tls.handshake_kind(), Some(expected));
                    if let Some(alpn) = alpn {
                        assert_eq!(tls.alpn_protocol(), Some(alpn));
                    }
                    tls.writer().write_all(b"x").map_err(native::Error::Io)?;
                    tls.send_close_notify();
                } else {
                    assert_eq!(failure, Some(rustls::Error::NoApplicationProtocol));
                }
                native::write(&mut tls, &socket)?;
            }
            Ok::<_, native::Error>(())
        },
        |server| {
            for (plan, kind) in plans {
                let addr = server.addr();
                let end = endpoint::Config::from(plan);
                let plan = client::Plan::<Tcp, Tls<roles::Client>>::try_new(Capacity::fixed::<1>())
                    .expect("client storage");
                let config = Needs::from_tree(&plan)
                    .expect("client requirements")
                    .resolve::<Balanced>()
                    .expect("driver configuration");
                let mut reports = Reports::<1>::new(config, [Id::fixed::<0>()]);
                creation::try_run(
                    config.with_queues(state::QUEUES), (), (),
                    |(), _, core| {
                        let Ok(wire) = plan.wire_domain().bind(end);
                        let store = plan.try_build(core.driver().storage()).expect("client port storage");
                        let handle = store.handle();
                        let machine = store.machine_in(wire, core.driver()).expect("client machine");
                        let result = core.with_quiesce(machine, TIMEOUT, |app| {
                            let result = app.drive(dope_fiber::fiber!('_ => async move {
                                let mut stream = handle.connect(addr).await
                                    .map_err(|cause| format!("{:?}", cause.map_ref(open::Error::cause)))
                                    .expect("TLS connect");
                                if kind.is_none() {
                                    let cause = stream.read().await.err().expect("ALPN rejected");
                                    assert!(matches!(
                                        cause.map_ref(terminal::Error::causes),
                                        read::Read::Wire((dope_tls::Error::Tls(rustls::Error::AlertReceived(AlertDescription::NoApplicationProtocol)), None))
                                    ));
                                    return;
                                }
                                let mut received = Vec::new();
                                while let Some(mut lease) = stream.read().await
                                    .map_err(|cause| format!("{:?}", cause.map_ref(terminal::Error::causes)))
                                    .expect("authenticated TLS read")
                                {
                                    while !lease.is_empty() {
                                        let head = lease.as_ref();
                                        let count = head.len();
                                        received.extend_from_slice(head);
                                        lease.try_consume(count).expect("consume response");
                                    }
                                }
                                assert_eq!(received, b"x");
                            }));
                            assert!(result.is_ok(), "TLS exchange completed");
                        });
                        assert!(result.is_ok(), "client shutdown");
                    },
                    &mut reports,
                )
                .as_ref()
                .map_err(creation::Error::cause)
                .expect("TLS driver");
                assert!(reports.events().expect("native retirement").is_empty());
            }
            server.finish().expect("peer joined").expect("native TLS peer");
        },
    ).expect("native TLS peer started");
}
