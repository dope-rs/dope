use dope::core::executor::{Build as _, session::Session};
use rustls::ClientConnection;
use std::convert::Infallible;
use std::{io::Write as _, sync::Arc};

use dope::core::{
    driver::{
        life::creation,
        route::{Id, KeyTag, table::conn::Capacity},
        settings::{claim::Needs, errors::Claim},
    },
    executor::{drive, session},
    io::transfer::Length as _,
};
use dope::manifold::{
    app::{creation::Error, env::Bundle},
    client::{attempt::queue::mailbox, conn::engine},
    network::wire::{open, terminal},
    timing::Balanced,
};
use dope::net::tcp::Tcp;
use dope_fiber::net::{client, error::read};
use dope_test::{
    harness::{peer, peer::AcceptScript, scenario::TIMEOUT},
    reclaim::{self, Reports},
};
use dope_tls::tls::{Tls, client::Plan, endpoint};
use o3::{
    base::Either,
    buffer::write::consume::{self, Consume as _},
};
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
    pub machine: engine::Machine<
        'w,
        'd,
        KeyTag<0>,
        &'scope client::Port<'w, 'd, Tcp, Tls<ClientConnection>>,
        &'scope mailbox::Domain<
            'd,
            Tcp,
            (),
            client::Outcome<'d, KeyTag<0>, open::Error<'w, Tls<ClientConnection>>>,
        >,
        Bundle<Tcp, Tls<ClientConnection>, Balanced>,
    >,
}

pub struct Case<const N: usize> {
    pub server: ServerConfig,
    pub plans: [(Plan, Option<HandshakeKind>); N],
}

impl<const N: usize> Case<N> {
    pub fn run(
        self,
        alpn: Option<&[u8]>,
        mut finish: impl for<'error> FnMut(
            Result<
                Result<
                    Result<
                        Result<
                            Result<(Vec<u8>, Option<bool>), Either<String, consume::Error>>,
                            drive::Error,
                        >,
                        session::Error<
                            Result<
                                Result<(Vec<u8>, Option<bool>), Either<String, consume::Error>>,
                                drive::Error,
                            >,
                        >,
                    >,
                    Error,
                >,
                creation::Cause<'error, &'error Infallible>,
            >,
        ),
    ) -> Result<
        (
            [Result<Result<Result<Vec<crate::common::Reported>, reclaim::Error>, Claim>, Error>; N],
            Result<Result<(), native::Error>, peer::Finish>,
        ),
        peer::Spawn,
    > {
        let Self { server, plans } = self;
        let server = Arc::new(server);
        let kinds = plans.each_ref().map(|(_, kind)| *kind);
        AcceptScript::with(
            move |accept| {
                for expected in kinds {
                    let socket = accept.accept().map_err(native::Error::Peer)?;
                    let mut tls = rustls::ServerConnection::new(Arc::clone(&server))
                        .map(rustls::Connection::Server)
                        .map_err(native::Error::Tls)?;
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
                        if let Some(cause) = failure {
                            return Err(native::Error::Tls(cause));
                        }
                        if tls.handshake_kind() != Some(expected)
                            || alpn.is_some_and(|alpn| tls.alpn_protocol() != Some(alpn))
                        {
                            return Err(native::Error::Handshake);
                        }
                        tls.writer().write_all(b"x").map_err(native::Error::Io)?;
                        tls.send_close_notify();
                    } else {
                        match failure {
                            Some(rustls::Error::NoApplicationProtocol) => {}
                            Some(cause) => return Err(native::Error::Tls(cause)),
                            None => return Err(native::Error::Handshake),
                        }
                    }
                    native::write(&mut tls, &socket)?;
                }
                Ok::<_, native::Error>(())
            },
            |server| {
                let reports = plans.map(|(plan, kind)| {
                let addr = server.addr();
                let end = endpoint::Config::from(plan);
                let plan = client::Plan::<Tcp, Tls<ClientConnection>>::try_new(Capacity::fixed::<1>())?;
                let config = match Needs::from_tree(&plan).and_then(|needs| needs.resolve::<Balanced>()) {
                    Ok(config) => config,
                    Err(cause) => return Ok(Err(cause)),
                };
                let mut reports = Reports::<1>::new(config, [Id::fixed::<0>()]);
                ().run(
                    config.with_queues(state::QUEUES), (), (),
                    &mut reports,
                    |(), _, core| {
                        let Ok(wire) = plan.wire_domain().bind(end);
                        let store = plan.try_build(core.driver().storage())?;
                        let handle = store.handle();
                        let machine = store.machine_in(wire, core.driver())?;
                        Ok(Session::run_for(core, machine, TIMEOUT, |app| {
                            app.drive(dope_fiber::fiber!('_ => async move {
                                let mut stream = handle.connect(addr).await
                                    .map_err(|cause| Either::Left(format!("{:?}", cause.map_ref(open::Error::cause))))?;
                                if kind.is_none() {
                                    let rejected = stream.read().await.err().map(|cause| matches!(
                                        cause.map_ref(terminal::Error::causes),
                                        read::Read::Wire((dope_tls::Error::Tls(rustls::Error::AlertReceived(AlertDescription::NoApplicationProtocol)), None))
                                    ));
                                    return Ok((Vec::new(), rejected));
                                }
                                let mut received = Vec::new();
                                while let Some(mut lease) = stream.read().await
                                    .map_err(|cause| Either::Left(format!("{:?}", cause.map_ref(terminal::Error::causes))))?
                                {
                                    while !lease.is_empty() {
                                        let head = lease.as_ref();
                                        let count = head.len();
                                        received.extend_from_slice(head);
                                        lease.try_consume(count).map_err(Either::Right)?;
                                    }
                                }
                                Ok((received, None))
                            }))
                        }))
                    },
                    &mut finish,
                );
                Ok(Ok(reports.into_events()))
            });
                (reports, server.finish())
            },
        )
    }
}
