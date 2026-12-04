use crate::common::{
    peer::Initial,
    retry::{BIND, ENDPOINT, Events},
};
use dope_quic::{runtime::endpoint::config::Config, wire::frame::decode::Cursor};

use crate::common::{
    recovery,
    runtime::relay::{self, Client},
    suite::peers::tls,
};
use dope::{
    core::{
        driver::route::Id,
        executor::{
            Build as _,
            drive::clock::{Bound, Span},
            session::Session,
        },
    },
    runtime::shutdown,
};
use dope_quic::{
    conn::life::{accept, options::Options, tls::servers},
    proto::{datagram::Sealed, param, path::Peer},
    runtime::{
        endpoint::{
            self, client,
            owner::{self, pool},
        },
        receive, routing,
    },
    security::relay::{Key, Ticket},
    stream,
    wire::packet::version,
};
use dope_test::harness::peer::{self, udp::Socket};
use dope_test::harness::scenario::TIMEOUT;
use std::{num::NonZero, time::Duration};

#[pin_project::pin_project]
#[derive(dope::Application)]
#[dispatcher(driver = 'd)]
struct TokenRoute<'case, 'd, 'tls, 'pool> {
    #[pin]
    #[app(control)]
    server: endpoint::Endpoint<
        'd,
        0,
        &'case mut relay::Events<'d>,
        stream::RecvBuffer<'d>,
        endpoint::Idle,
        owner::Pooled<'tls, routing::SingleRoute>,
        endpoint::Native<
            'd,
            0,
            &'case mut relay::Events<'d>,
            stream::RecvBuffer<'d>,
            Sealed<'pool>,
        >,
    >,
    #[pin]
    #[app(control)]
    client: endpoint::Endpoint<'d, 1, &'case mut Client>,
    #[pin]
    #[app(control)]
    reconnect: endpoint::Endpoint<'d, 2, &'case mut Client>,
}

#[test]
fn binds_token_routes() {
    let key = Key::try_new().expect("ticket key");
    let ticket = key.issue(0, "10.0.0.1:5000".parse().expect("original peer"));
    let changed = key.issue(0, "10.0.0.1:5001".parse().expect("changed peer"));
    for original in [None, Some(ticket)] {
        let (identity, public) = crate::common::peer::raw(0x39).expect("server identity");
        let mut options = Options::default();
        options.security.retry([0x9a; 32]);
        let auth = accept::Authority::<0>::new(identity.server().expect("server TLS"), options)
            .expect("server authority");
        let pool = servers::Pool::new(auth, NonZero::new(4).expect("handshake capacity"));
        let bind = routing::Single::new("127.0.0.1:0".parse().expect("native bind"));
        let config = Config {
            max_conns: 4,
            outgoing_capacity: 32,
            outgoing_bytes_capacity: 1200 * 32,
            packet_buffer_slots: 32,
            packet_buffer_bytes: 1200,
            ..ENDPOINT
        };
        let plan = endpoint::Plan::<0, receive::Adaptive>::single(config, &bind)
            .expect("relay endpoint plan");
        let client = client::Plan::<1>::new(BIND, config).expect("first client endpoint");
        let renew = client::Plan::<2>::new(BIND, config).expect("reconnect endpoint");
        let settings = Events::settings(64, ((&plan, client.as_ref()), renew.as_ref()))
            .expect("native resources");
        let socket = Socket::bind(([127, 0, 0, 1], 0).into()).expect("relay socket");
        let second = Socket::bind(([127, 0, 0, 1], 0).into()).expect("second relay socket");
        socket.nonblock(true);
        second.nonblock(true);
        let physical = socket.local_addr().expect("relay address");
        let auth = tls::client(public).expect("client authority");
        let (source, stop) = shutdown::Pair::new().expect("shutdown pair").split();

        let mut teardown =
            recovery::Teardown::new([Id::fixed::<0>(), Id::fixed::<1>(), Id::fixed::<2>()]);
        source.run(
            settings,
            (),
            (),
            &mut teardown,
            |_, _, core| {
                let mut events = relay::Events::default();
                let mut first = Client::default();
                let mut renewed = Client::default();
                let (server, client, renew, timeout) = {
                    let timeout = core
                        .driver_ref()
                        .clock()
                        .now()
                        .try_add(Duration::from_secs(3))
                        .expect("deadline");
                    let driver = core.driver();
                    let server = pool::Binding::new(&pool)
                        .bind_single(bind, &mut events, plan, driver)
                        .expect("single relay endpoint");
                    let client = client
                        .bind(&mut first, driver)
                        .expect("first native client");
                    let renew = renew
                        .bind(&mut renewed, driver)
                        .expect("reconnect native client");
                    (server, client, renew, timeout)
                };
                let remote = server.local_addr();
                let local = client.local_addr();
                let resumed = renew.local_addr();
                let bound: Bound<Span> = TIMEOUT.into();
                Session::run_for(
                    core,
                    TokenRoute {
                        server,
                        client,
                        reconnect: renew,
                    },
                    TIMEOUT,
                    |app| {
                        let handle = loop {
                            let mut turn = app.turn(bound)?;
                            if let Some((mut ports, step)) = turn.step() {
                                assert!(!timeout.is_due(step.now()), "token connect timed out");
                                let handle = ports
                                    .client
                                    .connect(
                                        step.now(),
                                        physical,
                                        &auth,
                                        param::Set::default(),
                                        vec![0x61; 8],
                                    )
                                    .expect("client connection");
                                drop(auth);
                                let _ = turn.finish()?;
                                break handle;
                            }
                            turn.wait(bound, Duration::ZERO)?;
                        };
                        let mut phase = 0;
                        let mut accepted = Vec::new();
                        let mut buffer = [0; 2048];
                        loop {
                            let mut turn = app.turn(bound)?;
                            if let Some((mut ports, step)) = turn.step() {
                                let now = step.now();
                                assert!(
                                    !timeout.is_due(now),
                                    "token test timed out in phase {}",
                                    phase
                                );
                                match socket.recv_from(&mut buffer[Ticket::LEN..]) {
                                    Err(peer::Error::Syscall(error)) if error.is_block() => {}
                                    received => {
                                        let (len, from) = received.expect("relay receive");
                                        if from == resumed {
                                            let packet = &buffer[Ticket::LEN..Ticket::LEN + len];
                                            if phase == 1
                                                && packet
                                                    .first()
                                                    .is_some_and(|byte| byte & 0xf0 == 0xc0)
                                            {
                                                let mut header = Cursor::new(
                                                    packet.get(5..).expect("native Initial prefix"),
                                                );
                                                for _ in 0..2 {
                                                    let length = usize::from(
                                                        header.array::<1>().expect("CID length")[0],
                                                    );
                                                    header
                                                        .bytes(length, length)
                                                        .expect("native CID");
                                                }
                                                let length =
                                                    header.varint().expect("native token length");
                                                let token =
                                                    header.data(length).expect("native token");
                                                assert_eq!(
                                                    token.len(),
                                                    24,
                                                    "NEW_TOKEN reaches reconnect Initial"
                                                );
                                                accepted = Initial::new(&[0x91; 8], &[0xa1; 8], 0)
                                                    .token(token)
                                                    .seal(&[0x01])
                                                    .expect("token-bearing Initial");
                                                let other = Some(if original.is_some() {
                                                    changed
                                                } else {
                                                    ticket
                                                });
                                                relay::send(&socket, remote, other, &accepted)
                                                    .expect("changed ticket send");
                                                relay::send(&second, remote, original, &accepted)
                                                    .expect("changed physical send");
                                                if original.is_some() {
                                                    relay::send(&socket, remote, None, &accepted)
                                                        .expect("relay token on direct path");
                                                }
                                                relay::send(
                                                    &socket,
                                                    remote,
                                                    original,
                                                    &relay::NEGOTIATION,
                                                )
                                                .expect("barrier send");
                                                phase = 2;
                                            }
                                        } else if from == remote {
                                            let packet = &buffer[Ticket::LEN..Ticket::LEN + len];
                                            if phase == 0 {
                                                let inner = match original {
                                                    Some(ticket) => packet
                                                        .strip_prefix(&ticket.as_bytes()[..])
                                                        .expect("original relay ticket"),
                                                    None => packet,
                                                };
                                                assert!(
                                                    !inner.is_empty(),
                                                    "authenticated handshake response"
                                                );
                                                assert_eq!(
                                                    socket
                                                        .send_to(inner, local)
                                                        .expect("client relay input"),
                                                    inner.len(),
                                                );
                                            } else if phase == 2 {
                                                let wire = if matches!(
                                                    packet.first(),
                                                    Some(0x14 | 0x16)
                                                ) {
                                                    &packet[Ticket::LEN..]
                                                } else {
                                                    packet
                                                };
                                                if version::Negotiation::decode(wire).is_ok() {
                                                    assert_eq!(
                                                        ports.server.handler().created.len(),
                                                        1,
                                                        "changed routes require fresh validation"
                                                    );
                                                    relay::send(
                                                        &socket, remote, original, &accepted,
                                                    )
                                                    .expect("same full route");
                                                    phase = 3;
                                                }
                                            }
                                        } else {
                                            assert_eq!(from, local);
                                            if phase == 0 {
                                                let wire = match original {
                                                    Some(ticket) => {
                                                        buffer[..Ticket::LEN]
                                                            .copy_from_slice(ticket.as_bytes());
                                                        &buffer[..Ticket::LEN + len]
                                                    }
                                                    None => &buffer[Ticket::LEN..Ticket::LEN + len],
                                                };
                                                assert_eq!(
                                                    socket
                                                        .send_to(wire, remote)
                                                        .expect("client relay send"),
                                                    wire.len(),
                                                );
                                            }
                                        }
                                    }
                                }
                                if phase == 0 {
                                    let saved = ports
                                        .client
                                        .connections(now)
                                        .run(handle, |conn| {
                                            conn.expect("client connection").1.try_saved()
                                        })
                                        .expect("saved capability");
                                    if let Some(saved) = saved {
                                        assert_eq!(ports.server.handler().created.len(), 1);
                                        if let Err(error) = ports.reconnect.reconnect(
                                            now,
                                            Options::default(),
                                            saved,
                                            routing::Plain,
                                        ) {
                                            panic!("reconnect setup: {:?}", error.error());
                                        }
                                        phase = 1;
                                    }
                                }
                                if phase == 3 && ports.server.handler().created.len() == 2 {
                                    let handle = ports.server.handler().created[1];
                                    let (_, _, view) = ports
                                        .server
                                        .inspect(handle)
                                        .expect("accepted token connection");
                                    let expected = original
                                        .map_or(Peer::from(physical), |ticket| {
                                            Peer::relayed(physical, ticket)
                                        });
                                    assert_eq!(view.path().ingress().peer(), Some(expected));
                                    assert!(
                                        view.output().activity.peer_address_validated,
                                        "NEW_TOKEN validates only its complete route"
                                    );
                                    assert!(
                                        ports.server.handler().received.is_empty(),
                                        "{:?}",
                                        ports.server.handler().received
                                    );
                                    assert_eq!(ports.server.handler().certificates, 0);
                                    assert_eq!(ports.client.handler().certificates, 0);
                                    stop.fire().expect("shutdown");
                                    let _ = turn.finish()?;
                                    break;
                                }
                            }
                            turn.wait(bound, Duration::ZERO)?;
                        }

                        app.run(TIMEOUT).map(|_| ())
                    },
                )
                .expect("session retirement")
                .expect("native application");
                assert!(
                    events.socket_failures.is_none(),
                    "{:?}",
                    events.socket_failures
                );
                assert!(events.received.is_empty(), "{:?}", events.received);
                assert!(first.received.is_none(), "{:?}", first.received);
                assert!(renewed.received.is_none(), "{:?}", renewed.received);
            },
            |result| result.expect("driver retirement"),
        );
        teardown.verify().expect("native retirement");
    }
}
