use crate::common::{
    peer::udp,
    protocol,
    recovery::Teardown,
    retry::{BIND, ENDPOINT, Events},
    suite::peers::{
        cid,
        packet::{self, Session, bytes},
        path,
        tls::Auth,
    },
};
use dope::{
    core::{
        driver::route,
        executor::{Build as _, session},
    },
    runtime::shutdown,
};
use dope_quic::{
    conn::{
        self, Epoch,
        life::{
            options::{self, Options},
            tls::clients,
        },
    },
    errors,
    proto::{datagram, param, path::Peer},
    runtime::endpoint::{Endpoint, client, config::Config, owner},
    wire::{frame, packet::cid::Id, varint::VarInt},
};
use dope_test::harness::{peer::udp::Socket, scenario::TIMEOUT};
use std::{net::Ipv4Addr, sync::Arc, time::Duration};

#[derive(Clone, Copy)]
enum Case {
    Preferred { empty: bool },
    Datagram(u64),
    MinimumUdp,
    Discovery(u64),
}

#[test]
fn preferred_server_id() {
    for empty in [false, true] {
        connect(Case::Preferred { empty });
    }
}

#[test]
fn peer_datagram_limits() {
    for case in [Case::Datagram(0), Case::Datagram(100), Case::MinimumUdp] {
        connect(case);
    }
}

#[test]
fn pmtu_loss_and_ceiling() {
    for ceiling in [1_500, 65_527] {
        connect(Case::Discovery(ceiling));
    }
}

fn connect(case: Case) {
    let prefer = matches!(case, Case::Preferred { .. });
    let id = Id::try_from(if prefer { packet::CID } else { [0x42; 8] }).expect("original CID");
    let local = if matches!(case, Case::Preferred { empty: true }) {
        Id::default()
    } else {
        id
    };
    let (client, server, _) = protocol::configs::<0x65, 8>().expect("TLS configuration");
    let auth =
        clients::Authority::try_new((client, Ipv4Addr::LOCALHOST)).expect("client authority");
    let params = if prefer {
        param::Set::default()
    } else {
        let limit = match case {
            Case::Datagram(value) => value,
            _ => 65_535,
        };
        let params = param::Set::builder().idle_ms(30_000).datagram(Some(limit));
        let params = if matches!(case, Case::MinimumUdp) {
            params.udp_max(1_200)
        } else {
            params
        };
        params.try_build().expect("peer parameters")
    };
    let mut encoded = Vec::new();
    params
        .bind_server(&local, &id, None, None)
        .encode(&mut encoded)
        .expect("server parameters");
    let options = if prefer {
        protocol::push(
            &mut encoded,
            VarInt::from_u8(0x0d),
            &protocol::PREFERRED[..49],
        )
        .expect("preferred address");
        Options::try_from(params).expect("preferred address options")
    } else {
        let mut draft = options::Config::default();
        draft.path.params = param::Set::builder()
            .idle_ms(30_000)
            .datagram(Some(65_535))
            .try_build()
            .expect("local parameters");
        draft.path.max_pmtu = match case {
            Case::Discovery(ceiling) => ceiling,
            _ => 1_500,
        };
        let mut options = Options::try_from(draft).expect("PMTU options");
        if matches!(case, Case::MinimumUdp) {
            options.security.reset(None);
        }
        options
    };
    let server = Session::try_server(Arc::new(server), local, id, encoded).expect("raw TLS server");
    let plan = client::Plan::<0>::new(
        BIND,
        Config {
            packet_buffer_bytes: if prefer { 2048 } else { u16::MAX as u32 },
            ..ENDPOINT
        },
    )
    .expect("native client");
    let settings = Events::settings(32, plan.as_ref()).expect("endpoint claim");
    let socket = Socket::bind(BIND).expect("server socket");
    socket.nonblock(true);
    let address = socket.local_addr().expect("server address");
    let (source, stop) = shutdown::Pair::new().expect("shutdown pair").split();
    let mut teardown = Teardown::new([route::Id::fixed::<0>()]);
    source.run(
        settings,
        (),
        (),
        &mut teardown,
        |(), _, core| {
            let deadline = core
                .driver_ref()
                .clock()
                .now()
                .try_add(TIMEOUT)
                .expect("connection deadline");
            let endpoint = plan
                .bind::<_, owner::Owned>(Auth::default(), core.driver())
                .expect("client endpoint");
            let remote = endpoint.local_addr();
            session::Session::run_for(core, endpoint, TIMEOUT, |app| {
                let handle = loop {
                    let mut turn = app.turn(()).expect("connect turn");
                    if let Some((mut endpoint, step)) = turn.step() {
                        assert!(!deadline.is_due(step.now()));
                        let handle = endpoint
                            .connect(step.now(), address, &auth, options, id.as_slice().to_vec())
                            .expect("client connection");
                        if !prefer {
                            endpoint.connections(step.now()).run(handle, |link| {
                                let (_, mut conn) = link.expect("new client");
                                assert_eq!(conn.view().payload_max(), None);
                                assert_eq!(
                                    conn.packets().try_datagram(b"x".to_vec()),
                                    Err(errors::SendFailure::Unsupported(b"x".to_vec()))
                                );
                            });
                        }
                        let _ = turn.finish().expect("finish connect");
                        break handle;
                    }
                    turn.wait((), Duration::from_millis(10))
                        .expect("connect wait");
                };
                let mut peer = path::Link {
                    session: server,
                    handle,
                    deadline,
                    remote,
                };
                let mut buffer = [0; 65_535];
                let initial = loop {
                    if let Some(wire) =
                        udp::recv(&socket, remote, &mut buffer).expect("receive datagram")
                    {
                        assert!(wire.len() >= 1_200);
                        break wire;
                    }
                    cid::advance(app, deadline).expect("peer exchange");
                };
                let endpoint = app.inspect();
                let (_, _, view) = endpoint.inspect(handle).expect("Initial flight");
                assert!(view.output().recovery.packet_journals.flight() >= 1_200);
                let _ = peer
                    .session
                    .receive(initial, &socket, remote, None)
                    .expect("server Initial");
                peer.session
                    .send(&socket, remote)
                    .expect("server first flight");

                let mut probe = None;
                loop {
                    if let Some(wire) =
                        udp::recv(&socket, remote, &mut buffer).expect("receive datagram")
                    {
                        assert!(wire.len() <= 65_507);
                        if let Some(wire) = peer
                            .session
                            .receive(wire, &socket, remote, None)
                            .expect("client flight")
                            && !prefer
                        {
                            let len = wire.len();
                            let number = peer
                                .session
                                .open(wire)
                                .expect("authenticated client flight")
                                .number()
                                .get();
                            if len > 1_200 {
                                if matches!(case, Case::Discovery(_)) {
                                    assert!(
                                        probe.replace((number, len)).is_none(),
                                        "one outstanding probe"
                                    );
                                } else {
                                    assert!(!matches!(case, Case::MinimumUdp), "peer UDP limit");
                                }
                            }
                        }
                        peer.session.send(&socket, remote).expect("server flight");
                    }
                    let endpoint = app.inspect();
                    let errors = &endpoint.handler().errors;
                    if let Some(error) = errors.first() {
                        assert!(matches!(case, Case::Preferred { empty: true }));
                        assert!(matches!(
                            error,
                            errors::Receive::Packet(conn::Error::TransportParameterMismatch)
                        ));
                        break;
                    }
                    let (_, _, view) = endpoint.inspect(handle).expect("live client");
                    if prefer {
                        if view.output().lifecycle.state.is_ready() {
                            assert!(matches!(case, Case::Preferred { empty: false }));
                            break;
                        }
                    } else if view.output().lifecycle.handshake_confirmed
                        && (probe.is_some() || !matches!(case, Case::Discovery(_)))
                    {
                        break;
                    }
                    cid::advance(app, deadline).expect("peer exchange");
                }
                if !prefer {
                    limits(app, &peer, id.as_slice().len(), case);
                    match case {
                        Case::MinimumUdp => foreign_path(app, &mut peer, &socket),
                        Case::Discovery(ceiling) => discover(
                            app,
                            &mut peer,
                            &socket,
                            &mut buffer,
                            id.as_slice().len(),
                            ceiling,
                            probe.expect("initial PMTU probe"),
                        ),
                        _ => {}
                    }
                }
                stop.fire().expect("shutdown");
                app.run(TIMEOUT).map(|_| ())
            })
            .expect("session retirement")
            .expect("client application");
        },
        |result| result.expect("driver retirement"),
    );
    teardown.verify().expect("endpoint retirement");
}

fn limits<'d>(
    app: &mut session::App<'_, '_, 'd, Endpoint<'d, 0, Auth<'d, 0>>, Teardown<1>, shutdown::Source>,
    peer: &path::Link<'d>,
    cid_len: usize,
    case: Case,
) {
    loop {
        let mut turn = app.turn(()).expect("negotiated limits");
        if let Some((mut endpoint, step)) = turn.step() {
            assert!(!peer.deadline.is_due(step.now()));
            assert!(endpoint.handler().errors.is_empty());
            endpoint.connections(step.now()).run(peer.handle, |link| {
                let (_, mut conn) = link.expect("established client");
                let view = conn.view();
                let out = view.output();
                assert_eq!(out.recovery.packet_journals.count(Epoch::Initial), 0);
                assert!(out.recovery.packet_journals.flight() <= out.cc.metrics().window());
                match case {
                    Case::Datagram(0) => assert_eq!(
                        conn.packets().try_datagram(vec![0; 10]),
                        Err(errors::SendFailure::Unsupported(vec![0; 10]))
                    ),
                    Case::Datagram(limit) => {
                        assert_eq!(limit, 100);
                        assert_eq!(view.payload_max(), Some(99));
                        conn.packets().try_datagram(vec![0; 99]).expect("99-byte peer limit");
                        assert_eq!(
                            conn.packets().try_datagram(vec![0; 100]),
                            Err(errors::SendFailure::TooLarge(vec![0; 100]))
                        );
                    }
                    _ => {
                        let mtu = out.cc.metrics().current_mtu();
                        assert_eq!(
                            view.payload_max(),
                            datagram::Arena::payload_max(mtu as usize, cid_len)
                        );
                        if matches!(case, Case::MinimumUdp) {
                            assert_eq!(mtu, 1_200);
                        }
                    }
                }
            });
            let _ = turn.finish().expect("finish limits");
            return;
        }
        turn.wait((), Duration::from_millis(10))
            .expect("limits wait");
    }
}

fn foreign_path<'d>(
    app: &mut session::App<'_, '_, 'd, Endpoint<'d, 0, Auth<'d, 0>>, Teardown<1>, shutdown::Source>,
    peer: &mut path::Link<'d>,
    active: &Socket<'_>,
) {
    let unknown = Socket::bind(BIND).expect("unknown server socket");
    let source = unknown.local_addr().expect("unknown address");
    let active = active.local_addr().expect("server address");
    let mut frames = vec![frame::TYPE_DATAGRAM];
    frames.extend_from_slice(b"wrong-server-path");
    peer.send(&unknown, &frames).expect("path send");
    loop {
        let mut turn = app.turn(()).expect("unknown source");
        if let Some((mut endpoint, step)) = turn.step() {
            assert!(!peer.deadline.is_due(step.now()));
            if let Some(error) = endpoint.handler().errors.first() {
                assert!(matches!(error, errors::Receive::Packet(conn::Error::Path(
                    conn::wire::path::Error::Policy {active: past, source: received}))
                    if past.addr() == active && received.addr() == source));
                endpoint.connections(step.now()).run(peer.handle, |link| {
                    let (_, mut conn) = link.expect("same client");
                    assert_eq!(
                        conn.view().path().ingress().peer().map(Peer::addr),
                        Some(active)
                    );
                    assert!(conn.packets().pop_datagram().is_none());
                    assert_eq!(conn.view().path().local.cids().count(), 1);
                    assert!(conn.view().output().lifecycle.state.is_ready());
                });
                let _ = turn.finish().expect("finish unknown source");
                return;
            }
        }
        turn.wait((), Duration::from_millis(10))
            .expect("unknown source wait");
    }
}

fn discover<'d>(
    app: &mut session::App<'_, '_, 'd, Endpoint<'d, 0, Auth<'d, 0>>, Teardown<1>, shutdown::Source>,
    peer: &mut path::Link<'d>,
    socket: &Socket<'_>,
    buffer: &mut [u8],
    cid_len: usize,
    ceiling: u64,
    mut probe: (u64, usize),
) {
    if ceiling == 1_500 {
        for attempt in 0..4 {
            assert_eq!(probe.1, if attempt < 3 { 1_350 } else { 1_274 });
            probe = loss(app, peer, socket, buffer, probe.1, attempt == 3);
        }
    }
    let minimum = if ceiling == 65_527 { 65_503 } else { 1_201 };
    loop {
        peer.send(socket, &bytes::ack(probe.0).expect("ACK number"))
            .expect("path send");
        let mut next = None;
        loop {
            for _ in 0..32 {
                let Some(packet) = peer.receive(socket, buffer).expect("path receive") else {
                    break;
                };
                assert!(packet.len <= 65_507);
                if packet.len > probe.1 {
                    assert!(
                        next.replace((packet.number, packet.len)).is_none(),
                        "one outstanding probe"
                    );
                }
            }
            let endpoint = app.inspect();
            assert!(endpoint.handler().errors.is_empty());
            let (_, _, view) = endpoint.inspect(peer.handle).expect("same discovered path");
            let out = view.output();
            let mtu = out.cc.metrics().current_mtu();
            assert!(out.recovery.packet_journals.flight() <= out.cc.metrics().window());
            assert_eq!(
                view.payload_max(),
                datagram::Arena::payload_max(mtu as usize, cid_len)
            );
            if mtu >= probe.1 as u64 {
                if mtu >= minimum {
                    assert!(mtu <= ceiling.min(65_507));
                    return;
                }
                if let Some(next) = next {
                    probe = next;
                    break;
                }
            }
            cid::advance(app, peer.deadline).expect("peer exchange");
        }
    }
}

fn loss<'d>(
    app: &mut session::App<'_, '_, 'd, Endpoint<'d, 0, Auth<'d, 0>>, Teardown<1>, shutdown::Source>,
    peer: &mut path::Link<'d>,
    socket: &Socket<'_>,
    buffer: &mut [u8],
    size: usize,
    lose: bool,
) -> (u64, usize) {
    let window = loop {
        let mut turn = app.turn(()).expect("feedback admission");
        if let Some((mut endpoint, step)) = turn.step() {
            assert!(!peer.deadline.is_due(step.now()));
            let window = endpoint.connections(step.now()).run(peer.handle, |link| {
                let (_, mut conn) = link.expect("same client");
                let view = conn.view();
                let out = view.output();
                assert_eq!(out.cc.metrics().current_mtu(), 1_200);
                assert_eq!(out.recovery.packet_journals.flight(), size as u64);
                let window = out.cc.metrics().window();
                for value in [3, 0, 1, 2].into_iter().skip(usize::from(!lose)) {
                    conn.packets().try_datagram(vec![value; 32])
                        .expect("original DATAGRAM input");
                }
                window
            });
            let _ = turn.finish().expect("finish feedback admission");
            break window;
        }
        turn.wait((), Duration::from_millis(10))
            .expect("feedback wait");
    };

    let mut passed = [None; 3];
    let mut lost = None;
    while passed.contains(&None) || lose && lost.is_none() {
        for _ in 0..32 {
            let Some(packet) = peer.receive(socket, buffer).expect("path receive") else {
                break;
            };
            assert!(packet.len <= 1_200);
            if let Some((_, [frame::TYPE_DATAGRAM, payload @ ..])) =
                packet.body.split_last_chunk::<33>()
            {
                let value = payload[0];
                assert!(payload.iter().all(|byte| *byte == value));
                if value == 3 {
                    assert!(lose && lost.replace(packet.len as u64).is_none());
                } else {
                    let slot = passed
                        .get_mut(usize::from(value))
                        .expect("sent payload marker");
                    assert!(slot.replace((packet.number, packet.len as u64)).is_none());
                }
            }
        }
        if passed.contains(&None) || lose && lost.is_none() {
            cid::advance(app, peer.deadline).expect("peer exchange");
        }
    }
    let passed = passed.map(|p| p.expect("three received DATAGRAMs"));
    let numbers = passed.map(|(number, _)| number);
    assert!(numbers.windows(2).all(|pair| pair[0] < pair[1]));
    let received = passed.iter().map(|(_, len)| len).sum::<u64>();
    let lost = lost.unwrap_or(0);
    let endpoint = app.inspect();
    let (_, _, view) = endpoint.inspect(peer.handle).expect("feedback flight");
    let flight = view.output().recovery.packet_journals.flight();
    assert_eq!(flight, size as u64 + lost + received);
    assert!(flight <= window);
    let chunks = numbers.chunk_by(|a, b| *a + 1 == *b);
    let count = chunks.clone().count();
    let mut ack = vec![frame::TYPE_ACK];
    ack.extend_from_slice(
        VarInt::try_from(numbers[2])
            .expect("largest received packet")
            .pack()
            .as_ref(),
    );
    ack.extend([0, (count - 1) as u8]);
    let mut previous = None;
    for chunk in chunks.rev() {
        if let Some(next) = previous {
            let last = chunk[chunk.len() - 1];
            ack.extend_from_slice(
                VarInt::try_from(next - last - 2)
                    .expect("ACK gap")
                    .pack()
                    .as_ref(),
            );
        }
        ack.push((chunk.len() - 1) as u8);
        previous = Some(chunk[0]);
    }
    peer.send(socket, &ack).expect("path send");
    let next = loop {
        if let Some(packet) = peer.receive(socket, buffer).expect("path receive")
            && packet.len > 1_200
        {
            break (packet.number, packet.len);
        }
        cid::advance(app, peer.deadline).expect("peer exchange");
    };
    let endpoint = app.inspect();
    assert!(endpoint.handler().errors.is_empty());
    let (_, _, view) = endpoint.inspect(peer.handle).expect("settled probe loss");
    let out = view.output();
    let expected = if lost == 0 {
        window + received
    } else {
        (window + received) / 2
    };
    assert!(expected > 2_400);
    assert_eq!(out.cc.metrics().window(), expected);
    assert_eq!(out.recovery.packet_journals.flight(), next.1 as u64);
    assert_eq!(out.recovery.packet_journals.count(Epoch::Application), 1);
    assert_eq!(out.cc.metrics().current_mtu(), 1_200);
    next
}
