use crate::common::{
    peer::{Initial, sealer, udp},
    protocol,
    recovery::Teardown,
    retry::{BIND, ENDPOINT, Events},
    suite::peers::{
        packet::{
            Session, bytes,
            flight::Flight,
            frames::{Frames, Item},
            initial_key, receive_open,
        },
        tls::Auth,
    },
};
use dope::{
    core::{
        driver::route::Id,
        executor::{
            Build as _,
            drive::clock::{Bound, Span},
            session,
        },
    },
    runtime::shutdown,
};
use dope_quic::{
    conn::{
        self, Epoch, id,
        life::{
            options::{self, Options, capacity::Capacity},
            status,
            tls::clients,
        },
    },
    errors,
    proto::param,
    runtime::endpoint::{Endpoint, config::Config, server},
    security::crypto::error,
    stream::RecvBuffer,
    wire::{
        frame,
        packet::{cid, long},
    },
};
use dope_test::harness::{peer::udp::Socket, scenario::TIMEOUT};
use rustls::{Side, crypto::aws_lc_rs::cipher_suite};
use std::{
    net::{Ipv4Addr, SocketAddr},
    sync::Arc,
    time::Duration,
};

type Installed<'d> = Endpoint<'d, 0, Auth<'d, 0>, RecvBuffer<'d, false>>;
type App<'a, 'env, 'd> = session::App<'a, 'env, 'd, Installed<'d>, Teardown<1>, shutdown::Source>;
type Handle<'d> = id::Handle<id::Driver<'d>, 0>;
type View<'a, 'd> = status::View<'a, 'd, 0, RecvBuffer<'d, false>>;

const WAIT: Duration = Duration::from_millis(10);

fn progress(app: &mut App<'_, '_, '_>, bound: Bound<Span>) {
    let mut turn = app.turn(bound).expect("connection deadline");
    let _ = turn.step();
    turn.wait(bound, WAIT).expect("native progress");
}

fn inspect<'a, 'd>(endpoint: &'a Installed<'d>, handle: Handle<'d>) -> View<'a, 'd> {
    let (handler, (), view) = endpoint.inspect(handle).expect("retained connection");
    assert!(handler.errors.is_empty(), "{:?}", handler.errors);
    assert!(
        handler.certificates.is_empty(),
        "{:?}",
        handler.certificates
    );
    view
}

fn count(view: View<'_, '_>, epoch: Epoch) -> usize {
    view.output().recovery.packet_journals.count(epoch)
}

fn counts(view: View<'_, '_>) -> [usize; 3] {
    [Epoch::Initial, Epoch::Handshake, Epoch::Application].map(|epoch| count(view, epoch))
}

fn ack(peer: &mut Session, socket: &Socket<'_>, remote: SocketAddr, number: u64) {
    let packet = peer
        .packet(&bytes::ack(number).expect("ACK number"))
        .expect("application ACK");
    udp::send(socket, remote, &packet).expect("send datagram");
}

#[test]
fn recovers_key_phases() {
    for (packets, suite) in [
        (2, cipher_suite::TLS13_AES_128_GCM_SHA256),
        (3, cipher_suite::TLS13_AES_256_GCM_SHA384),
        (1, cipher_suite::TLS13_CHACHA20_POLY1305_SHA256),
    ] {
        let (client, mut server, _) = protocol::configs::<0x39, 16>().expect("TLS config");
        protocol::suite(&mut server, suite).expect("cipher suite");
        let auth = clients::Authority::try_new((client.clone(), Ipv4Addr::LOCALHOST))
            .expect("client authority");
        let raw = Arc::new(server.clone());
        server.send_tls13_tickets = 1;
        let params = param::Set::builder()
            .idle_ms(if packets == 1 { 0 } else { 30_000 })
            .datagram(Some(65_535))
            .try_build()
            .expect("transport parameters");
        let local = cid::Id::try_from([0x71; 9]).expect("raw server CID");
        let original = cid::Id::try_from([0x42; 8]).expect("original CID");
        let mut encoded = Vec::new();
        params
            .bind_server(&local, &original, None, None)
            .encode(&mut encoded)
            .expect("server parameters");
        let mut srv_peer = Session::try_server(raw, local, original, encoded).expect("raw server");
        let mut cli_peer = Session::try_new(client, &params).expect("raw client");
        let plan = server::Plan::<0>::new(
            BIND,
            server,
            Options::try_from(params.clone()).expect("options"),
            Config {
                max_conns: 2,
                ..ENDPOINT
            },
        )
        .expect("endpoint");
        let settings = Events::settings(32, plan.as_ref()).expect("endpoint claims");
        let socket = Socket::bind(BIND).expect("peer socket");
        socket.nonblock(true);
        let address = socket.local_addr().expect("peer address");
        let (source, stop) = shutdown::Pair::new().expect("shutdown pair").split();
        let mut teardown = Teardown::new([Id::fixed::<0>()]);
        source.run(
            settings,
            (),
            (),
            &mut teardown,
            |(), _, core| {
                let bound: Bound<Span> = Duration::from_secs(30).into();
                let endpoint = plan
                    .bind(Auth::default(), core.driver())
                    .expect("bound endpoint");
                let remote = endpoint.local_addr();
                session::Session::run_for(core, endpoint, TIMEOUT, |app| {
                    let mut config = options::Config::default();
                    config.path.params = params;
                    config.journals.crypto = Capacity::constant::<1>();
                    if packets == 2 {
                        config.journals.packet = Capacity::constant::<2>();
                    }
                    let options = Options::try_from(config).expect("client journals");
                    let client = loop {
                        let mut turn = app.turn(bound).expect("connect deadline");
                        if let Some((mut endpoint, step)) = turn.step() {
                            let handle = endpoint
                                .connect(
                                    step.now(),
                                    address,
                                    &auth,
                                    options,
                                    original.as_slice().to_vec(),
                                )
                                .expect("client connection");
                            turn.finish().expect("connect");
                            break handle;
                        }
                        turn.wait(bound, WAIT).expect("connect wait");
                    };
                    let mut flight = Flight {
                        socket: &socket,
                        remote,
                        address,
                        bound,
                        handle: client,
                        peer: &mut srv_peer,
                    };
                    client_initial(app, &mut flight, original, packets);
                    if packets == 2 {
                        reorder_handshake(app, &mut flight, original, local);
                    } else {
                        flight.peer.send(&socket, remote).expect("server flight");
                    }
                    client_handshake(app, &mut flight, packets == 2);
                    let pending = if packets == 1 {
                        Some(pending_datagram(app, &mut flight))
                    } else {
                        None
                    };
                    confirm(app, &mut flight, pending, packets == 2);
                    if packets == 2 {
                        journal_pressure(app, &mut flight);
                    }
                    let server = server_recovery(app, &mut flight, &mut cli_peer);
                    for (peer, handle) in [(&mut srv_peer, client), (&mut cli_peer, server)] {
                        key_update(
                            app,
                            bound,
                            &socket,
                            remote,
                            peer,
                            handle,
                            handle == client,
                            packets == 2,
                        );
                    }
                    stop.fire().expect("shutdown");
                    app.run(TIMEOUT).map(|_| ())
                })
                .expect("native retirement")
                .expect("application");
            },
            |result| result.expect("driver retirement"),
        );
        teardown.verify().expect("endpoint retirement");
    }
}

fn client_initial<'d>(
    app: &mut App<'_, '_, 'd>,
    flight: &mut Flight<'_, 'd>,
    original: cid::Id,
    packets: usize,
) {
    let mut buffer = [0; 2048];
    let received = {
        let key = initial_key(original.as_slice(), Side::Server).expect("client Initial key");
        let mut received = Vec::new();
        let mut crypto = Vec::new();
        loop {
            if let Some(wire) =
                udp::recv(flight.socket, flight.remote, &mut buffer).expect("receive datagram")
            {
                let number = received.len();
                received.push(wire.to_vec());
                let header = long::Admission::try_new(wire).expect("Initial admission");
                assert_eq!(header.dcid().into_slice(), original.as_slice());
                let (datagram, failure) = header.decrypt(&key).expect("Initial protection");
                assert!(failure.is_none(), "{failure:?}");
                let mut datagram = datagram.into_inner();
                let packet = datagram.initial().expect("Initial").expect("Initial range");
                assert_eq!(packet.number(), number as u64);
                match number {
                    0 => crypto.extend_from_slice(packet.body()),
                    1 => assert_eq!(packet.body(), crypto),
                    _ => {
                        let (tag, tail) = packet.body().split_first().expect("PING probe");
                        assert_eq!(*tag, frame::TYPE_PING);
                        assert!(tail.iter().all(|&tag| tag == frame::TYPE_PADDING));
                    }
                }
                assert!(datagram.into_inner().is_empty());
            }
            let mut turn = app.turn(flight.bound).expect("Initial PTO");
            if let Some((endpoint, _)) = turn.step() {
                let view = inspect(&endpoint, flight.handle);
                let initial = count(view, Epoch::Initial);
                assert!(initial >= received.len());
                if received.len() == packets {
                    assert_eq!(initial, packets);
                    if packets == 2 {
                        assert!(view.output().activity.peer_address_validated);
                        let rtt = &view.output().recovery.rtt;
                        assert_eq!((rtt.smoothed_rtt, rtt.min_rtt), (None, None));
                    }
                }
            }
            if received.len() == packets {
                turn.finish().expect("finish Initial PTO");
                break received;
            }
            turn.wait(flight.bound, WAIT).expect("Initial PTO wait");
        }
    };
    for mut wire in received.into_iter().rev() {
        let header = long::Admission::try_new(wire.as_mut_slice()).expect("retained Initial");
        assert!(
            flight
                .peer
                .read_initial(header, flight.socket, flight.remote, None)
                .expect("reordered CRYPTO")
                .is_none()
        );
    }
    if packets != 1 {
        return;
    }
    loop {
        let mut turn = app.turn(flight.bound).expect("Initial ACK fallback");
        if let Some((endpoint, _)) = turn.step() {
            let view = inspect(&endpoint, flight.handle);
            let life = &view.output().lifecycle;
            assert!(!life.state.is_ready() && !life.handshake_confirmed);
            if count(view, Epoch::Initial) == 0 {
                assert_eq!(count(view, Epoch::Handshake), 0);
                assert_eq!(count(view, Epoch::Application), 0);
                assert_eq!(view.output().recovery.packet_journals.flight(), 0);
                assert!(view.next_timer().is_some());
                turn.finish().expect("observe fallback");
                break;
            }
        }
        turn.wait(flight.bound, WAIT).expect("Initial ACK wait");
    }
    loop {
        if let Some(wire) =
            udp::recv(flight.socket, flight.remote, &mut buffer).expect("receive datagram")
        {
            let header = long::Admission::try_new(wire).expect("fallback Initial");
            assert!(
                flight
                    .peer
                    .read_initial(header, flight.socket, flight.remote, None)
                    .expect("authenticated fallback")
                    .is_none()
            );
            let view = inspect(app.inspect().get_ref(), flight.handle);
            assert!(
                !view.output().lifecycle.state.is_ready()
                    && !view.output().lifecycle.handshake_confirmed
            );
            assert_ne!(count(view, Epoch::Initial), 0);
            assert_ne!(view.output().recovery.packet_journals.flight(), 0);
            break;
        }
        progress(app, flight.bound);
    }
}

fn reorder_handshake<'d>(
    app: &mut App<'_, '_, 'd>,
    flight: &mut Flight<'_, 'd>,
    original: cid::Id,
    local: cid::Id,
) {
    flight
        .peer
        .send(flight.socket, flight.address)
        .expect("retain server flight");
    let mut buffer = [0; 2048];
    let mut captured = [None, None];
    loop {
        if let Some((wire, from)) =
            udp::recv_from(flight.socket, &mut buffer).expect("receive datagram")
        {
            if from == flight.address {
                let initial = wire[0] & 0xf0 == 0xc0;
                assert!(initial || wire[0] & 0xf0 == 0xe0);
                assert!(
                    captured[usize::from(!initial)]
                        .replace(wire.to_vec())
                        .is_none()
                );
            } else {
                assert_eq!(from, flight.remote);
                assert!(
                    flight
                        .peer
                        .receive(wire, flight.socket, flight.address, None)
                        .expect("Initial progress")
                        .is_none()
                );
            }
        }
        let mut turn = app.turn(flight.bound).expect("capture flight");
        let _ = turn.step();
        if captured.iter().all(Option::is_some) {
            turn.finish().expect("finish capture");
            break;
        }
        turn.wait(flight.bound, WAIT).expect("flight wait");
    }
    let [initial, hs] = captured.map(|wire| wire.expect("captured packet"));
    udp::send(flight.socket, flight.remote, &hs).expect("send datagram");
    udp::send(flight.socket, flight.remote, &initial).expect("send datagram");
    let number = {
        let key = initial_key(original.as_slice(), Side::Client).expect("server Initial key");
        let mut number = 3;
        let mut probes = 0;
        loop {
            if let Some((wire, from)) =
                udp::recv_from(flight.socket, &mut buffer).expect("receive datagram")
            {
                if from == flight.address {
                    udp::send(flight.socket, flight.remote, wire).expect("send datagram");
                    if wire[0] & 0xf0 == 0xc0 {
                        let (datagram, failure) = long::Admission::try_new(wire)
                            .expect("server Initial ACK")
                            .decrypt(&key)
                            .expect("server ACK protection");
                        assert!(failure.is_none(), "{failure:?}");
                        let mut datagram = datagram.into_inner();
                        number = datagram
                            .initial()
                            .expect("Initial")
                            .expect("ACK range")
                            .number()
                            + 1;
                        assert!(datagram.into_inner().is_empty());
                    }
                } else {
                    assert_eq!(from, flight.remote);
                    let hs = wire[0] & 0xf0 == 0xe0;
                    assert!(
                        flight
                            .peer
                            .receive(wire, flight.socket, flight.address, None)
                            .expect("Handshake probe")
                            .is_none()
                    );
                    if hs {
                        probes += 1;
                        assert_eq!(
                            count(
                                inspect(app.inspect().get_ref(), flight.handle),
                                Epoch::Initial
                            ),
                            0
                        );
                    }
                }
            }
            let mut turn = app.turn(flight.bound).expect("Handshake PTO");
            if let Some((endpoint, _)) = turn.step()
                && probes >= 2
                && count(inspect(&endpoint, flight.handle), Epoch::Handshake) == 0
            {
                turn.finish().expect("consume probe ACK");
                break number;
            }
            turn.wait(flight.bound, WAIT).expect("Handshake PTO wait");
        }
    };
    let mut seal = sealer::Raw::initial(original.as_slice(), Side::Server, number)
        .expect("retired Initial key");
    let ping = Initial::new(flight.peer.target.as_slice(), local.as_slice(), number)
        .seal_with(&[frame::TYPE_PING], &mut seal)
        .expect("retired Initial");
    udp::send(flight.socket, flight.remote, &ping).expect("send datagram");
    udp::send(flight.socket, flight.remote, &hs).expect("send datagram");
}

fn client_handshake<'d>(app: &mut App<'_, '_, 'd>, flight: &mut Flight<'_, 'd>, shuffled: bool) {
    let mut buffer = [0; 2048];
    loop {
        if let Some(wire) = flight.output(&mut buffer).expect("peer datagram") {
            let hs = wire[0] & 0xf0 == 0xe0;
            if shuffled {
                assert_ne!(wire[0] & 0xf0, 0xc0, "Initial keys were retired");
            }
            let probe = shuffled && !flight.peer.tls.is_handshaking() && hs;
            let ack_to = if shuffled {
                flight.address
            } else {
                flight.remote
            };
            let _ =
                receive_open(flight.peer, wire, flight.socket, ack_to).expect("client TLS packet");
            flight
                .peer
                .send(flight.socket, flight.remote)
                .expect("server TLS progress");
            if probe {
                let view = inspect(app.inspect().get_ref(), flight.handle);
                assert!(view.output().lifecycle.state.is_ready());
                assert!(!view.output().lifecycle.handshake_confirmed);
                assert_eq!(counts(view), [0, 2, 0]);
                return;
            }
        }
        let ready = !shuffled
            && !flight.peer.tls.is_handshaking()
            && inspect(app.inspect().get_ref(), flight.handle)
                .output()
                .lifecycle
                .state
                .is_ready();
        let mut turn = app.turn(flight.bound).expect("client handshake");
        let _ = turn.step();
        if ready {
            turn.finish().expect("finish handshake");
            return;
        }
        turn.wait(flight.bound, WAIT).expect("handshake wait");
    }
}

fn pending_datagram<'d>(app: &mut App<'_, '_, 'd>, flight: &mut Flight<'_, 'd>) -> u64 {
    let mut buffer = [0; 2048];
    loop {
        if let Some(number) = flight.number(&mut buffer).expect("authenticated flight") {
            ack(flight.peer, flight.socket, flight.remote, number);
        }
        let mut turn = app.turn(flight.bound).expect("Handshake ACK");
        if let Some((endpoint, _)) = turn.step() {
            let view = inspect(&endpoint, flight.handle);
            assert!(view.output().lifecycle.state.is_ready());
            assert!(!view.output().lifecycle.handshake_confirmed);
            let [initial, hs, _] = counts(view);
            assert_eq!(initial, 0);
            if hs == 0 {
                turn.finish().expect("consume Handshake ACK");
                break;
            }
        }
        turn.wait(flight.bound, WAIT).expect("Handshake ACK wait");
    }
    loop {
        let mut turn = app.turn(flight.bound).expect("unconfirmed DATAGRAM");
        if let Some((mut endpoint, step)) = turn.step() {
            endpoint.connections(step.now()).run(flight.handle, |link| {
                link.expect("unconfirmed client")
                    .1
                    .packets().try_datagram(b"pending".to_vec())
                    .expect("admitted DATAGRAM");
            });
            turn.finish().expect("queue unconfirmed data");
            break;
        }
        turn.wait(flight.bound, WAIT).expect("DATAGRAM wait");
    }
    let number = loop {
        if let Some(number) = flight.number(&mut buffer).expect("authenticated flight") {
            break number;
        }
        progress(app, flight.bound);
    };
    loop {
        let mut turn = app.turn(flight.bound).expect("unconfirmed flight");
        if let Some((endpoint, _)) = turn.step() {
            let view = inspect(&endpoint, flight.handle);
            assert!(!view.output().lifecycle.handshake_confirmed);
            if view.output().datagrams.len() == 0 && count(view, Epoch::Application) != 0 {
                assert!(view.next_timer().is_none());
                turn.finish().expect("observe no application PTO");
                return number;
            }
        }
        turn.wait(flight.bound, WAIT).expect("unconfirmed wait");
    }
}

fn confirm<'d>(
    app: &mut App<'_, '_, 'd>,
    flight: &mut Flight<'_, 'd>,
    pending: Option<u64>,
    shuffled: bool,
) {
    udp::send(
        flight.socket,
        flight.remote,
        &flight
            .peer
            .packet(&[frame::TYPE_HANDSHAKE_DONE])
            .expect("HANDSHAKE_DONE"),
    )
    .expect("send datagram");
    let mut buffer = [0; 2048];
    loop {
        if pending.is_none()
            && let Some(wire) = flight.output(&mut buffer).expect("peer datagram")
        {
            let _ = receive_open(flight.peer, wire, flight.socket, flight.remote)
                .expect("confirmation output");
        }
        let mut turn = app.turn(flight.bound).expect("confirmation");
        if let Some((endpoint, step)) = turn.step() {
            let view = inspect(&endpoint, flight.handle);
            if view.output().lifecycle.handshake_confirmed
                && (!shuffled
                    || endpoint
                        .deadline(step.now())
                        .is_none_or(|due| due > step.now().into_raw()))
            {
                assert!(view.output().lifecycle.state.is_ready());
                assert_eq!(count(view, Epoch::Handshake), 0);
                if pending.is_some() {
                    assert_ne!(count(view, Epoch::Application), 0);
                    assert!(view.next_timer().is_some());
                }
                turn.finish().expect("observe confirmation");
                break;
            }
        }
        turn.wait(flight.bound, WAIT).expect("confirmation wait");
    }
    let Some(number) = pending else { return };
    ack(flight.peer, flight.socket, flight.remote, number);
    loop {
        if let Some(number) = flight.number(&mut buffer).expect("authenticated flight") {
            ack(flight.peer, flight.socket, flight.remote, number);
        }
        let mut turn = app.turn(flight.bound).expect("application ACK");
        if let Some((endpoint, _)) = turn.step() {
            let view = inspect(&endpoint, flight.handle);
            assert!(view.output().lifecycle.handshake_confirmed);
            if count(view, Epoch::Application) == 0 {
                assert_eq!(view.output().datagrams.len(), 0);
                turn.finish().expect("retire acknowledged flight");
                return;
            }
        }
        turn.wait(flight.bound, WAIT).expect("application ACK wait");
    }
}

fn journal_pressure<'d>(app: &mut App<'_, '_, 'd>, flight: &mut Flight<'_, 'd>) {
    loop {
        let mut turn = app.turn(flight.bound).expect("journal queue");
        if let Some((mut endpoint, step)) = turn.step() {
            endpoint.connections(step.now()).run(flight.handle, |link| {
                let (_, mut link) = link.expect("constrained client");
                for byte in [0x31, 0x32] {
                    link.packets().try_datagram(vec![byte; 1150])
                        .expect("queued datagram");
                }
            });
            turn.finish().expect("queue both datagrams");
            break;
        }
        turn.wait(flight.bound, WAIT).expect("journal queue wait");
    }
    let mut buffer = [0; 2048];
    for expected in [0x31, 0x32] {
        loop {
            if let Some(wire) = flight.output(&mut buffer).expect("peer datagram") {
                if let Some(packet) = receive_open(flight.peer, wire, flight.socket, flight.remote)
                    .expect("application output")
                {
                    let number = packet.number().get();
                    let mut frames = Frames::new(packet.body());
                    while matches!(
                        frames.rest().first(),
                        Some(&frame::TYPE_PADDING | &frame::TYPE_ACK | &frame::TYPE_ACK_ECN)
                    ) {
                        frames.read()
                            .expect("native frame")
                            .expect("acknowledgement or padding");
                    }
                    let body = frames.rest();
                    let datagram = body.first() == Some(&frame::TYPE_DATAGRAM);
                    if datagram {
                        assert_eq!(&body[1..], &[expected; 1150]);
                    }
                    if datagram && expected == 0x31 {
                        loop {
                            let mut turn = app.turn(flight.bound).expect("journal pressure");
                            if let Some((endpoint, step)) = turn.step() {
                                let view = inspect(&endpoint, flight.handle);
                                assert!(view.output().lifecycle.state.is_ready());
                                assert_eq!(view.output().datagrams.len(), 1);
                                assert!((1..=2).contains(&count(view, Epoch::Application)));
                                if endpoint
                                    .deadline(step.now())
                                    .is_none_or(|due| due > step.now().into_raw())
                                {
                                    turn.finish().expect("observe pending datagram");
                                    break;
                                }
                            }
                            turn.wait(flight.bound, WAIT)
                                .expect("journal pressure wait");
                        }
                    }
                    if !body.is_empty() {
                        ack(flight.peer, flight.socket, flight.remote, number);
                    }
                    if datagram {
                        break;
                    }
                }
            }
            progress(app, flight.bound);
        }
    }
    assert_eq!(
        inspect(app.inspect().get_ref(), flight.handle)
            .output()
            .datagrams
            .len(),
        0
    );
}

fn is_local(wire: &[u8], local: cid::Id) -> bool {
    let start = if wire[0] & 0x80 == 0 { 1 } else { 6 };
    let id = local.as_slice();
    wire.get(start..start + id.len()) == Some(id)
}

fn server_recovery<'d>(
    app: &mut App<'_, '_, 'd>,
    flight: &mut Flight<'_, 'd>,
    peer: &mut Session,
) -> Handle<'d> {
    udp::send(
        flight.socket,
        flight.remote,
        &peer.initial().expect("second client Initial"),
    )
    .expect("send datagram");
    let mut buffer = [0; 2048];
    {
        let mut initial: Option<Vec<u8>> = None;
        let mut hs: Option<Vec<u8>> = None;
        let mut finished = None;
        let finish = loop {
            let mut resent = false;
            if let Some(wire) = flight.output(&mut buffer).expect("peer datagram") {
                if is_local(wire, flight.peer.local) {
                    let _ = receive_open(flight.peer, wire, flight.socket, flight.remote)
                        .expect("first client packet");
                } else {
                    let init_pkt = wire[0] & 0xf0 == 0xc0;
                    let hs_pkt = wire[0] & 0xf0 == 0xe0;
                    let init_pto = init_pkt && finished.is_some();
                    if init_pkt {
                        assert!(wire.len() >= 1200, "server Initial packet floor");
                        if init_pto {
                            if let Some(previous) = initial.take() {
                                assert_ne!(wire, previous.as_slice());
                            }
                        } else {
                            initial = Some(wire.to_vec());
                        }
                    }
                    resent = hs_pkt && finished.is_some() && wire.len() > 69;
                    if hs_pkt && hs.is_none() {
                        assert!(wire.len() > 69, "CRYPTO exceeds a PING-only packet");
                        hs = Some(wire.to_vec());
                    }
                    if resent {
                        assert!(initial.is_none(), "Initial PTO precedes Handshake PTO");
                        assert_ne!(wire, hs.take().expect("original Handshake").as_slice());
                    }
                    let hold = (init_pkt || hs_pkt) && !init_pto && !resent;
                    let ack_to = if hold { flight.address } else { flight.remote };
                    assert!(
                        peer.receive(wire, flight.socket, ack_to, None)
                            .expect("server TLS flight")
                            .is_none()
                    );
                    if finished.is_none() && !peer.tls.is_handshaking() {
                        finished = Some(peer.finish(None).expect("client Finished"));
                    }
                }
            }
            let mut turn = app.turn(flight.bound).expect("server PTO");
            let _ = turn.step();
            if resent {
                turn.finish().expect("observe retransmitted CRYPTO");
                break finished.expect("retained Finished");
            }
            turn.wait(flight.bound, WAIT).expect("server PTO wait");
        };
        udp::send(flight.socket, flight.remote, &finish).expect("send datagram");
    }
    let mut done = false;
    let mut ticket: Option<(u64, Vec<u8>)> = None;
    let mut repeated = false;
    let mut acks = Vec::new();
    loop {
        let ready = app
            .inspect()
            .get_ref()
            .handler()
            .ready
            .filter(|&id| id != flight.handle);
        if ready.is_some()
            && let Some(wire) = flight.output(&mut buffer).expect("peer datagram")
        {
            if is_local(wire, flight.peer.local) {
                let _ = receive_open(flight.peer, wire, flight.socket, flight.remote)
                    .expect("first client output");
            } else if let Some(packet) =
                receive_open(peer, wire, flight.socket, flight.remote).expect("server confirmation")
            {
                let number = packet.number().get();
                acks.push(number);
                let mut frames = Frames::new(packet.body());
                while !frames.rest().is_empty() {
                    let before = frames.rest();
                    match frames.read()
                        .expect("native frame")
                        .expect("server frame")
                    {
                        Item::Done => done = true,
                        Item::Crypto { offset, data } => {
                            peer.crypto_data(Epoch::Application, offset, data)
                                .expect("post-handshake CRYPTO");
                            let encoded = &before[1..before.len() - frames.rest().len()];
                            match &ticket {
                                None => ticket = Some((number, encoded.to_vec())),
                                Some((first, expected))
                                    if *first != number && encoded == expected =>
                                {
                                    assert!(number > *first);
                                    repeated = true;
                                }
                                Some(_) => {}
                            }
                        }
                        other => assert!(
                            matches!(
                                other,
                                Item::Padding
                                    | Item::Ping
                                    | Item::Ack { .. }
                                    | Item::NewToken(_)
                                    | Item::NewCid { .. }
                            ),
                            "unexpected confirmation frame {other:?}"
                        ),
                    }
                }
            }
        }
        if done && repeated {
            for number in acks.drain(..) {
                ack(peer, flight.socket, flight.remote, number);
            }
        }
        let mut turn = app.turn(flight.bound).expect("ticket PTO");
        if let (Some((endpoint, _)), Some(handle)) = (turn.step(), ready)
            && done
            && repeated
            && count(inspect(&endpoint, handle), Epoch::Application) == 0
        {
            turn.finish().expect("retire ticket acknowledgements");
            return handle;
        }
        turn.wait(flight.bound, WAIT).expect("ticket PTO wait");
    }
}

fn key_update<'d>(
    app: &mut App<'_, '_, 'd>,
    bound: Bound<Span>,
    socket: &Socket<'_>,
    remote: SocketAddr,
    peer: &mut Session,
    handle: Handle<'d>,
    rotate: bool,
    verified: bool,
) {
    let first = peer.packet(&[frame::TYPE_DATAGRAM, 0]).expect("old first");
    let old_low = peer.packet(&[frame::TYPE_DATAGRAM, 1]).expect("old lower");
    if rotate {
        loop {
            let mut turn = app.turn(bound).expect("local key update");
            if let Some((mut endpoint, step)) = turn.step() {
                endpoint.connections(step.now()).run(handle, |link| {
                    let (_, mut link) = link.expect("established client");
                    link.update_keys(step.now()).expect("first key update");
                    assert!(matches!(
                        link.update_keys(step.now()),
                        Err(conn::Error::KeyUpdate)
                    ));
                });
                turn.finish().expect("commit local update");
                break;
            }
            turn.wait(bound, WAIT).expect("key update wait");
        }
    }
    let old_key = peer.wire.update(None).expect("new generation");
    let new_low = peer.packet(&[frame::TYPE_DATAGRAM, 2]).expect("new lower");
    let new_key = peer.wire.update(Some(old_key)).expect("old generation");
    let old_high = peer.packet(&[frame::TYPE_DATAGRAM, 3]).expect("old higher");
    let _ = peer.wire.update(Some(new_key)).expect("new generation");
    let new_high = peer.packet(&[frame::TYPE_DATAGRAM, 4]).expect("new higher");
    let prior = app.inspect().get_ref().handler().errors.len();
    for wire in [first, new_high, new_low, old_low, old_high] {
        udp::send(socket, remote, &wire).expect("send datagram");
    }
    let mut received = Vec::new();
    loop {
        let handler = app.inspect().get_ref().handler();
        let new = &handler.errors[prior..];
        let failed = !new.is_empty();
        if failed {
            assert!(
                matches!(
                    new,
                    [errors::Receive::Packet(conn::Error::Crypto(
                        error::Error::Decrypt(rustls::Error::DecryptError)
                    ))]
                ),
                "{new:?}"
            );
        }
        let mut turn = app.turn(bound).expect("key phase receive");
        if let Some((mut endpoint, step)) = turn.step() {
            endpoint.connections(step.now()).run(handle, |link| {
                let (_, mut link) = link.expect("retained connection");
                while let Some(bytes) = link.packets().pop_datagram() {
                    received.push(bytes);
                }
                let state = link.view().output();
                assert!(state.lifecycle.state.is_ready());
                if verified {
                    assert!(state.activity.peer_address_validated);
                }
            });
        }
        if received.len() == 4 && failed {
            assert!(
                received
                    .iter()
                    .map(AsRef::as_ref)
                    .eq([&[0][..], &[4], &[2], &[1]])
            );
            turn.finish().expect("observed both generations");
            return;
        }
        assert!(received.len() <= 4);
        turn.wait(bound, WAIT).expect("key phase wait");
    }
}
