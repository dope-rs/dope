pub mod common;

use common::{
    peer, recovery,
    suite::{
        mux::install::{self, Counter},
        peers::packet::{self, Session, params},
    },
};
use dope::{
    core::{
        driver::{
            life::domain,
            route::Id,
            settings::{self, claim::Needs},
        },
        executor::{
            drive::clock::{Bound, Span},
            session,
        },
        io::datagram::payload::Len,
    },
    runtime::shutdown,
};
use dope_quic::{
    conn::life::options::Options,
    errors,
    proto::{cid::Rotation, param},
    runtime::{
        endpoint::{config::Config, server},
        receive,
    },
    wire::packet::{cid, long::initial},
};
use dope_test::harness::{peer as native, peer::udp::Socket, scenario::TIMEOUT};
use std::{sync::Arc, time::Duration};

const ENDPOINT: Config = Config {
    max_conns: 1,
    outgoing_capacity: 8,
    outgoing_bytes_capacity: 16 << 10,
    packet_buffer_slots: 8,
    packet_buffer_bytes: 2048,
    cid_rotation: Rotation::disabled(),
    opening_lifetime: None,
};

#[test]
fn installs_then_rebinds() {
    let (key, _) = peer::raw(0x7a).expect("server identity");
    let plan = server::Plan::<0, receive::Copied>::new(
        common::retry::BIND,
        key.server().expect("server TLS"),
        Options::default(),
        ENDPOINT,
    )
    .expect("server plan");
    let settings = Needs::from_tree(plan.as_ref())
        .expect("endpoint claim")
        .apply_exact(Config::driver(settings::Datagram::new(
            settings::Buffers::try_from(32_u32).expect("receive slots"),
            Len::try_from(ENDPOINT.packet_buffer_bytes).expect("receive capacity"),
        )))
        .expect("native resources");
    let socket = Socket::bind(common::retry::BIND).expect("peer socket");
    let dcid = [1_u8, 1, 2, 3, 4, 5, 6, 7];
    let initial = install::initial(&dcid, &[0x91; 8]).expect("alias Initial");
    let (source, stop) = shutdown::Pair::new().expect("shutdown pair").split();
    let generation = recovery::executor(source, settings);
    let mut teardown = recovery::Teardown::new([Id::fixed::<0>()]);
    let mut native = domain::Teardown::default();
    generation
        .run(
            &mut native,
            (),
            (),
            |(), _, core| {
                let mut events = Counter::default();
                let endpoint = plan
                    .bind(&mut events, core.driver())
                    .expect("server endpoint");
                let remote = endpoint.local_addr();
                let mut completion = session::Completion::new();
                core.with_quiesce(&mut completion, endpoint, TIMEOUT, |app| {
                    let bound: Bound<Span> = TIMEOUT.into();
                    assert_eq!(
                        socket.send_to(&initial, remote).expect("first Initial"),
                        initial.len()
                    );
                    let (first, received) = loop {
                        let mut turn = app.turn(bound).expect("install turn");
                        let admitted = turn.step().and_then(|(mut endpoint, step)| {
                            let handle = endpoint.sole()?;
                            assert_eq!(endpoint.handler().created, 1);
                            let received = endpoint.with_conn(step.now(), handle, |connection| {
                                let connection = connection.expect("installed row");
                                let view = connection.view();
                                let cids: Vec<_> = view.local_cids().map(<[u8]>::to_vec).collect();
                                assert_eq!(cids.len(), 1);
                                assert!(cids.iter().all(|cid| cid.as_slice() != dcid.as_slice()));
                                usize::try_from(view.received()).expect("received Initial extent")
                            });
                            Some((handle, received))
                        });
                        if let Some(admitted) = admitted {
                            let _ = turn.finish().expect("install settlement");
                            break admitted;
                        }
                        turn.wait(bound, Duration::from_millis(10))
                            .expect("install wait");
                    };
                    assert_eq!(
                        socket.send_to(&initial, remote).expect("repeated alias"),
                        initial.len()
                    );
                    loop {
                        let mut turn = app.turn(bound).expect("alias turn");
                        let consumed = turn.step().is_some_and(|(mut endpoint, step)| {
                            assert_eq!(endpoint.sole(), Some(first));
                            assert_eq!(endpoint.handler().created, 1);
                            endpoint.with_conn(step.now(), first, |connection| {
                                usize::try_from(
                                    connection.expect("same alias row").view().received(),
                                )
                                .expect("received alias extent")
                                    >= received + initial.len()
                            })
                        });
                        if consumed {
                            let _ = turn.finish().expect("alias settlement");
                            break;
                        }
                        turn.wait(bound, Duration::from_millis(10))
                            .expect("alias wait");
                    }
                    loop {
                        let mut turn = app.turn(bound).expect("close turn");
                        if let Some((mut endpoint, step)) = turn.step() {
                            assert_eq!(endpoint.try_close(step.now(), first), Ok(()));
                            turn.wait(bound, Duration::from_millis(10))
                                .expect("close progress");
                            break;
                        }
                        turn.wait(bound, Duration::from_millis(10))
                            .expect("close admission");
                    }
                    loop {
                        let mut turn = app.turn(bound).expect("row retirement turn");
                        let retired = turn.step().is_some_and(|(mut endpoint, step)| {
                            if endpoint.len() != 0 {
                                return false;
                            }
                            assert!(endpoint.inspect(first).is_none());
                            assert_eq!(endpoint.handler().closed, [first]);
                            endpoint.with_conn(step.now(), first, |connection| {
                                assert!(matches!(connection, Err(errors::Access::InvalidHandle)));
                            });
                            true
                        });
                        if retired {
                            let _ = turn.finish().expect("row retirement settlement");
                            break;
                        }
                        turn.wait(bound, Duration::from_millis(10))
                            .expect("row retirement wait");
                    }
                    assert_eq!(
                        socket
                            .send_to(&initial, remote)
                            .expect("replacement Initial"),
                        initial.len()
                    );
                    loop {
                        let mut turn = app.turn(bound).expect("replacement turn");
                        let installed = turn.step().is_some_and(|(endpoint, _)| {
                            let Some(second) = endpoint.sole() else {
                                return false;
                            };
                            assert_ne!(second, first);
                            assert_eq!(second.index(), first.index());
                            assert_eq!(second.generation(), first.generation() + 1);
                            assert_eq!(endpoint.handler().created, 2);
                            assert_eq!(endpoint.handler().certificates, 0);
                            true
                        });
                        if installed {
                            let _ = turn.finish().expect("replacement settlement");
                            break;
                        }
                        turn.wait(bound, Duration::from_millis(10))
                            .expect("replacement wait");
                    }
                    stop.fire().expect("shutdown");
                    app.run_for(TIMEOUT).map(|_| ())
                })
                .expect("native retirement")
                .expect("application");
                assert!(events.received.is_none(), "{:?}", events.received);
            },
            &mut teardown,
        )
        .as_ref()
        .map_err(|error| error.cause())
        .expect("driver retirement");
    teardown.verify().expect("native receive retirement");
}

#[test]
fn shares_server_cid() {
    let (client, server, _) = params::configs::<0x7a, 8>().expect("TLS configuration");
    let params = param::Set::default();
    let original = cid::Id::try_from([1_u8, 1, 2, 3, 4, 5, 6, 7]).expect("original destination");
    let local = cid::Id::try_from(packet::CID).expect("client source");
    let mut encoded = Vec::new();
    params
        .bind_client(&local)
        .encode(&mut encoded)
        .expect("client parameters");
    let mut client =
        Session::try_parts(Arc::new(client), local, original, encoded).expect("original client");
    let initial = client.initial().expect("client Initial");
    let options = Options::builder()
        .params(params)
        .reset(Some([0x5c; 32]))
        .try_build()
        .expect("server reset policy");
    let plan =
        server::Plan::<0, receive::Copied>::new(common::retry::BIND, server, options, ENDPOINT)
            .expect("native server");
    let settings = Needs::from_tree(plan.as_ref())
        .expect("endpoint claim")
        .apply_exact(Config::driver(settings::Datagram::new(
            settings::Buffers::try_from(32_u32).expect("receive slots"),
            Len::try_from(ENDPOINT.packet_buffer_bytes).expect("receive capacity"),
        )))
        .expect("native resources");
    let socket = Socket::bind(common::retry::BIND).expect("client socket");
    socket.nonblock(true);
    let (source, stop) = shutdown::Pair::new().expect("shutdown pair").split();
    let generation = recovery::executor(source, settings);
    let mut teardown = recovery::Teardown::new([Id::fixed::<0>()]);
    let mut native = domain::Teardown::default();
    generation
        .run(
            &mut native,
            (),
            (),
            |(), _, core| {
                let mut events = Counter::default();
                let endpoint = plan
                    .bind(&mut events, core.driver())
                    .expect("server endpoint");
                let remote = endpoint.local_addr();
                let mut completion = session::Completion::new();
                core.with_quiesce(&mut completion, endpoint, TIMEOUT, |app| {
                    let bound: Bound<Span> = TIMEOUT.into();
                    let mut scid = None;
                    let mut buffer = [0; 2048];
                    assert_eq!(
                        socket.send_to(&initial, remote).expect("Initial send"),
                        initial.len()
                    );
                    loop {
                        let turn = app.turn(bound).expect("handshake turn");
                        match socket.recv_from(&mut buffer) {
                            Err(native::Error::Syscall(error)) if error.is_block() => {}
                            result => {
                                let (len, from) = result.expect("server flight");
                                assert_eq!(from, remote);
                                if let Ok(header) = initial::Prefix::decode(&buffer[..len]) {
                                    let issued = header.scid.into_owned();
                                    assert_ne!(issued, original);
                                    if let Some(scid) = scid.as_ref() {
                                        assert_eq!(scid, &issued);
                                    } else {
                                        scid = Some(issued);
                                    }
                                }
                                let _ = client
                                    .receive(&mut buffer[..len], &socket, remote, None)
                                    .expect("server TLS flight");
                            }
                        }
                        if !client.tls.is_handshaking() {
                            let _ = turn.finish().expect("handshake settlement");
                            break;
                        }
                        turn.wait(bound, Duration::from_millis(10))
                            .expect("handshake wait");
                    }
                    let scid = scid.expect("native server Initial");
                    let server_params = param::Codec::decode(
                        client
                            .tls
                            .quic_transport_parameters()
                            .expect("authenticated server parameters"),
                    )
                    .expect("server parameter codec");
                    assert_eq!(
                        server_params.identity().initial().map(|cid| cid.as_slice()),
                        Some(scid.as_slice()),
                    );
                    let finish = client.finish(None).expect("client Finished once");
                    assert_eq!(
                        socket.send_to(&finish, remote).expect("Finished send"),
                        finish.len()
                    );
                    loop {
                        let mut turn = app.turn(bound).expect("server established turn");
                        let established = turn.step().is_some_and(|(mut endpoint, step)| {
                            let Some(handle) = endpoint.sole() else {
                                return false;
                            };
                            endpoint.with_conn(step.now(), handle, |connection| {
                                let connection = connection.expect("live server row");
                                let view = connection.view();
                                if !view.is_ready() {
                                    return false;
                                }
                                assert!(view.local_cids().any(|cid| cid == scid.as_slice()));
                                true
                            })
                        });
                        if established {
                            let _ = turn.finish().expect("server established settlement");
                            break;
                        }
                        turn.wait(bound, Duration::from_millis(10))
                            .expect("server established wait");
                    }
                    stop.fire().expect("shutdown");
                    app.run_for(TIMEOUT).map(|_| ())
                })
                .expect("native retirement")
                .expect("application");
                assert!(events.received.is_none(), "{:?}", events.received);
            },
            &mut teardown,
        )
        .as_ref()
        .map_err(|error| error.cause())
        .expect("driver retirement");
    teardown.verify().expect("native receive retirement");
}

#[test]
fn rejects_foreign_close() {
    use dope::core::{
        Errno,
        io::{Reclaimed, event::batch::Flow},
    };
    use dope_test::reclaim::Reports;

    let (identity, _) = peer::raw(0x7a).expect("server identity");
    let first = server::Plan::<0, receive::Copied>::new(
        common::retry::BIND,
        identity.server().expect("first server TLS"),
        Options::default(),
        ENDPOINT,
    )
    .expect("first endpoint plan");
    let second = server::Plan::<0, receive::Copied>::new(
        common::retry::BIND,
        identity.server().expect("second server TLS"),
        Options::default(),
        ENDPOINT,
    )
    .expect("same endpoint resource plan");
    let settings = Needs::from_tree(first.as_ref())
        .expect("one installed endpoint at a time")
        .apply_exact(Config::driver(settings::Datagram::new(
            settings::Buffers::try_from(32_u32).expect("receive slots"),
            Len::try_from(ENDPOINT.packet_buffer_bytes).expect("receive capacity"),
        )))
        .expect("native resources");
    let socket = Socket::bind(common::retry::BIND).expect("peer socket");
    let initial = install::initial(&[0x31; 8], &[0x42; 8]).expect("Initial");
    let mut reports = Reports::<1>::new(settings, [Id::fixed::<0>()]);
    let (source, stop) = shutdown::Pair::new().expect("shutdown pair").split();
    let generation = recovery::executor(source, settings);
    let mut native = domain::Teardown::default();
    generation
        .run(
            &mut native,
            (),
            (),
            |(), _, core| {
                let mut events = Counter::default();
                let endpoint = first
                    .bind(&mut events, core.driver())
                    .expect("first native endpoint");
                let remote = endpoint.local_addr();
                let mut completion = session::Completion::new();
                let first = core
                    .with_quiesce(&mut completion, endpoint, TIMEOUT, |app| {
                        let bound: Bound<Span> = TIMEOUT.into();
                        assert_eq!(
                            socket.send_to(&initial, remote).expect("first Initial"),
                            initial.len()
                        );
                        let handle = loop {
                            let mut turn = app.turn(bound).expect("first install turn");
                            let handle = turn.step().and_then(|(mut endpoint, step)| {
                                let handle = endpoint.sole()?;
                                assert_eq!(endpoint.handler().created, 1);
                                assert!(endpoint.handler().closed.is_empty());
                                endpoint
                                    .try_close(step.now(), handle)
                                    .expect("first own close");
                                Some(handle)
                            });
                            if let Some(handle) = handle {
                                turn.wait(bound, Duration::from_millis(10))
                                    .expect("first close progress");
                                break handle;
                            }
                            turn.wait(bound, Duration::from_millis(10))
                                .expect("first install wait");
                        };
                        loop {
                            let mut turn = app.turn(bound).expect("first retirement turn");
                            let retired = turn.step().is_some_and(|(endpoint, _)| {
                                if endpoint.len() != 0 {
                                    return false;
                                }
                                assert_eq!(endpoint.handler().closed, [handle]);
                                true
                            });
                            if retired {
                                if !turn.finish().expect("first completion turn") {
                                    app.complete(bound).expect("first native completion");
                                }
                                break;
                            }
                            turn.wait(bound, Duration::from_millis(10))
                                .expect("first retirement wait");
                        }
                        handle
                    })
                    .expect("first native retirement");
                assert!(events.received.is_none(), "{:?}", events.received);

                let mut events = Counter::default();
                let endpoint = second
                    .bind(&mut events, core.driver())
                    .expect("second native endpoint");
                let remote = endpoint.local_addr();
                let mut completion = session::Completion::new();
                core.with_quiesce(&mut completion, endpoint, TIMEOUT, |app| {
                    let bound: Bound<Span> = TIMEOUT.into();
                    assert_eq!(
                        socket.send_to(&initial, remote).expect("second Initial"),
                        initial.len()
                    );
                    let (second, received) = loop {
                        let mut turn = app.turn(bound).expect("second install turn");
                        let admitted = turn.step().and_then(|(mut endpoint, step)| {
                            let second = endpoint.sole()?;
                            assert_eq!(first.position(), second.position());
                            assert_eq!(first.generation(), second.generation());
                            assert_ne!(first.domain(), second.domain());
                            assert_eq!(
                                endpoint.try_close(step.now(), first),
                                Err(errors::Access::InvalidHandle)
                            );
                            assert_eq!(endpoint.len(), 1);
                            assert_eq!(endpoint.handler().created, 1);
                            assert!(endpoint.handler().closed.is_empty());
                            let received = endpoint.with_conn(step.now(), second, |connection| {
                                usize::try_from(
                                    connection.expect("unaffected owner").view().received(),
                                )
                                .expect("received extent")
                            });
                            Some((second, received))
                        });
                        if let Some(admitted) = admitted {
                            let _ = turn.finish().expect("foreign rejection settlement");
                            break admitted;
                        }
                        turn.wait(bound, Duration::from_millis(10))
                            .expect("second install wait");
                    };
                    assert_eq!(
                        socket
                            .send_to(&initial, remote)
                            .expect("same second Initial"),
                        initial.len()
                    );
                    loop {
                        let mut turn = app.turn(bound).expect("same-owner alias turn");
                        let consumed = turn.step().is_some_and(|(mut endpoint, step)| {
                            let received_now =
                                endpoint.with_conn(step.now(), second, |connection| {
                                    usize::try_from(
                                        connection.expect("unchanged row").view().received(),
                                    )
                                    .expect("received extent")
                                });
                            if received_now < received + initial.len() {
                                return false;
                            }
                            assert_eq!(endpoint.sole(), Some(second));
                            assert_eq!(endpoint.handler().created, 1);
                            assert_eq!(endpoint.try_close(step.now(), second), Ok(()));
                            true
                        });
                        if consumed {
                            turn.wait(bound, Duration::from_millis(10))
                                .expect("second close progress");
                            break;
                        }
                        turn.wait(bound, Duration::from_millis(10))
                            .expect("same-owner alias wait");
                    }
                    loop {
                        let mut turn = app.turn(bound).expect("second retirement turn");
                        let retired = turn.step().is_some_and(|(endpoint, _)| {
                            if endpoint.len() != 0 {
                                return false;
                            }
                            assert_eq!(endpoint.handler().closed, [second]);
                            true
                        });
                        if retired {
                            let _ = turn.finish().expect("second retirement settlement");
                            break;
                        }
                        turn.wait(bound, Duration::from_millis(10))
                            .expect("second retirement wait");
                    }
                    stop.fire().expect("shutdown");
                    app.run_for(TIMEOUT).map(|_| ())
                })
                .expect("second native retirement")
                .expect("application");
                assert!(events.received.is_none(), "{:?}", events.received);
            },
            &mut reports,
        )
        .as_ref()
        .map_err(|error| error.cause())
        .expect("driver retirement");
    let events = reports.events().expect("native ownership reports");
    let route: dope::core::driver::route::Route = Id::fixed::<0>().into();
    assert_eq!(events.len(), 3);
    assert_eq!(
        events
            .iter()
            .filter(|event| matches!(event, Reclaimed::Shutdown))
            .count(),
        1
    );
    for event in events {
        match event {
            Reclaimed::RecvRoute {
                target,
                result: Err(Errno::CANCELED),
                flow: Flow::Last,
            } => {
                assert_eq!(target.route(), route);
            }
            Reclaimed::Shutdown => {}
            event => panic!("unexpected reclaimed operation: {event:?}"),
        }
    }
}
