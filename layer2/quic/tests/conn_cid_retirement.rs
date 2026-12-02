pub mod common;

use common::{
    peer, recovery,
    suite::{
        mux::dispatch::ReplyEvents,
        peers::packet::{Error as PeerError, Session, bytes},
    },
};
use dope::{
    core::{
        driver::{life::domain, route::Id},
        executor::session,
    },
    runtime::shutdown,
};
use dope_quic::{
    conn::{Epoch, life::options::Options},
    proto::param,
    runtime::{endpoint::server, receive},
    wire::{frame, varint::VarInt},
};
use dope_test::harness::{peer as native, peer::udp::Socket, scenario::TIMEOUT};
use std::time::Duration;

#[test]
fn peer_ack_recycles_retirements() {
    let params = param::Set::builder()
        .initial_data(4096)
        .stream_uni(2048)
        .uni_count(3)
        .try_build()
        .expect("original peer parameters");
    let options = Options::builder()
        .params(params.clone())
        .recv_parts(1)
        .local_uni(3)
        .try_build()
        .expect("original peer options");
    let (identity, public) = peer::raw(0x60).expect("original peer identity");
    let config = dope_tls::config::raw::Identity::client(public).expect("client TLS");
    let mut peer = Session::try_new(config, &params).expect("original TLS peer");
    let initial = peer.initial().expect("original Initial");
    let plan = server::Plan::<0, receive::Copied>::new(
        common::retry::BIND,
        identity.server().expect("server TLS"),
        options,
        common::retry::ENDPOINT,
    )
    .expect("native retirement server");
    let settings =
        common::retry::Events::settings(32, plan.as_ref()).expect("actual endpoint claim");
    let active = Socket::bind(common::retry::BIND).expect("peer socket");
    active.nonblock(true);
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
                let (endpoint, timeout) = {
                    let driver = core.driver();
                    let timeout = driver
                        .clock()
                        .now()
                        .try_add(Duration::from_secs(2))
                        .expect("native retirement deadline");
                    let endpoint = plan
                        .bind(ReplyEvents::default(), driver)
                        .expect("installed retirement server");
                    (endpoint, timeout)
                };
                let remote = endpoint.local_addr();
                let mut completion = session::Completion::new();
                core.with_quiesce(&mut completion, endpoint, TIMEOUT, |app| {
                    assert_eq!(
                        active.send_to(&initial, remote).expect("Initial send"),
                        initial.len(),
                    );
                    let mut received = Vec::new();
                    let finished = loop {
                        let mut buffer = [0; 2048];
                        let finished = match active.recv_from(&mut buffer) {
                            Err(native::Error::Syscall(error)) if error.is_block() => None,
                            result => {
                                let (len, from) = result.expect("native handshake output");
                                assert_eq!(from, remote);
                                if let Some(wire) = peer
                                    .receive(&mut buffer[..len], &active, remote, None)
                                    .expect("native TLS flight")
                                {
                                    received.push(
                                        peer.open(wire)
                                            .expect("authenticated handshake output")
                                            .number()
                                            .get(),
                                    );
                                }
                                match peer.finish(None) {
                                    Err(PeerError::NotDone) => None,
                                    result => Some(result.expect("client Finished")),
                                }
                            }
                        };
                        let mut turn = app.turn_wall().expect("native handshake turn");
                        if let Some((_endpoint, step)) = turn.step() {
                            assert!(!timeout.is_due(step.now()), "handshake deadline");
                        }
                        if let Some(finished) = finished {
                            let _ = turn.finish().expect("finish handshake turn");
                            break finished;
                        }
                        turn.wait_wall(Duration::from_millis(10))
                            .expect("native handshake wait");
                    };
                    assert_eq!(
                        active.send_to(&finished, remote).expect("Finished send"),
                        finished.len(),
                    );
                    let handle = loop {
                        for _ in 0..32 {
                            let mut buffer = [0; 2048];
                            match active.recv_from(&mut buffer) {
                                Err(native::Error::Syscall(error)) if error.is_block() => break,
                                result => {
                                    let (len, from) = result.expect("native handshake output");
                                    assert_eq!(from, remote);
                                    if let Some(wire) = peer
                                        .receive(&mut buffer[..len], &active, remote, None)
                                        .expect("native TLS flight")
                                    {
                                        received.push(
                                            peer.open(wire)
                                                .expect("authenticated handshake output")
                                                .number()
                                                .get(),
                                        );
                                    }
                                }
                            }
                        }
                        let mut turn = app.turn_wall().expect("native establishment turn");
                        let handle = if let Some((endpoint, step)) = turn.step() {
                            assert!(!timeout.is_due(step.now()), "establishment deadline");
                            assert!(endpoint.handler().errors.is_empty());
                            endpoint.handler().ready
                        } else {
                            None
                        };
                        if let Some(handle) = handle
                            && !received.is_empty()
                        {
                            let _ = turn.finish().expect("finish establishment turn");
                            break handle;
                        }
                        turn.wait_wall(Duration::from_millis(10))
                            .expect("native establishment wait");
                    };

                    let mut frames = Vec::new();
                    for number in received {
                        frames.push(frame::TYPE_ACK);
                        VarInt::new(number)
                            .expect("received packet number")
                            .encode(&mut frames)
                            .expect("ACK largest");
                        frames.extend_from_slice(&[0, 0, 0]);
                    }
                    let ack = peer.packet(&frames).expect("setup ACK packet");
                    assert_eq!(
                        active.send_to(&ack, remote).expect("setup ACK send"),
                        ack.len(),
                    );
                    loop {
                        for _ in 0..32 {
                            let mut buffer = [0; 2048];
                            let (len, from) = match active.recv_from(&mut buffer) {
                                Err(native::Error::Syscall(error)) if error.is_block() => break,
                                result => result.expect("native setup output"),
                            };
                            assert_eq!(from, remote);
                            if let Some(wire) = peer
                                .receive(&mut buffer[..len], &active, remote, None)
                                .expect("native setup packet")
                            {
                                let opened = peer.open(wire).expect("authenticated setup output");
                                let number = opened.number().get();
                                let mut ack = vec![frame::TYPE_ACK];
                                VarInt::new(number)
                                    .expect("received packet number")
                                    .encode(&mut ack)
                                    .expect("ACK largest");
                                ack.extend_from_slice(&[0, 0, 0]);
                                let wire = peer.packet(&ack).expect("setup ACK packet");
                                assert_eq!(
                                    active.send_to(&wire, remote).expect("setup ACK send"),
                                    wire.len(),
                                );
                            }
                        }
                        let mut turn = app.turn_wall().expect("native setup settlement");
                        let settled = if let Some((mut endpoint, step)) = turn.step() {
                            let now = step.now();
                            assert!(!timeout.is_due(now), "setup ACK deadline");
                            assert!(endpoint.handler().errors.is_empty());
                            endpoint.with_conn(now, handle, |connection| {
                                let conn = connection.expect("same live connection");
                                let view = conn.view();
                                view.unacked(Epoch::Initial) == 0
                                    && view.unacked(Epoch::Handshake) == 0
                                    && view.unacked(Epoch::Application) == 0
                            })
                        } else {
                            false
                        };
                        if settled {
                            let _ = turn.finish().expect("finish setup settlement");
                            break;
                        }
                        turn.wait_wall(Duration::from_millis(10))
                            .expect("native setup wait");
                    }

                    for (sequence, floor, expected, destination) in
                        [(2, 2, 0, 2), (1, 0, 1, 2), (3, 3, 2, 3), (67, 67, 3, 67)]
                    {
                        let wire = peer
                            .packet(&bytes::notice(sequence, floor).expect("CID notice"))
                            .expect("protected CID notice");
                        assert_eq!(
                            active.send_to(&wire, remote).expect("CID notice send"),
                            wire.len(),
                        );
                        let mut retired = Vec::new();
                        loop {
                            for _ in 0..32 {
                                let mut buffer = [0; 2048];
                                let (len, from) = match active.recv_from(&mut buffer) {
                                    Err(native::Error::Syscall(error)) if error.is_block() => break,
                                    result => result.expect("native retirement output"),
                                };
                                assert_eq!(from, remote);
                                let Some(wire) = peer
                                    .receive(&mut buffer[..len], &active, remote, None)
                                    .expect("native retirement packet")
                                else {
                                    continue;
                                };
                                let cid: [u8; 8] = wire[1..9].try_into().expect("destination CID");
                                let opened = peer.open(wire).expect("authenticated retirement");
                                let number = opened.number().get();
                                let mut rest = opened.body();
                                while let Some((&tag, tail)) = rest.split_first() {
                                    let mut cursor = frame::decode::Cursor::new(tail);
                                    match tag {
                                        frame::TYPE_PADDING
                                        | frame::TYPE_PING
                                        | frame::TYPE_HANDSHAKE_DONE => {}
                                        frame::TYPE_ACK | frame::TYPE_ACK_ECN => {
                                            let largest = cursor.varint().expect("ACK largest");
                                            cursor.skip().expect("ACK delay");
                                            let count = cursor.varint().expect("ACK count");
                                            let first = cursor.varint().expect("ACK first");
                                            cursor
                                                .ranges(count, largest, first)
                                                .expect("ACK ranges");
                                            if tag == frame::TYPE_ACK_ECN {
                                                for _ in 0..3 {
                                                    cursor.skip().expect("ACK ECN");
                                                }
                                            }
                                        }
                                        frame::TYPE_CRYPTO => {
                                            cursor.skip().expect("CRYPTO offset");
                                            let len = cursor.varint().expect("CRYPTO length");
                                            cursor.data(len).expect("CRYPTO bytes");
                                        }
                                        frame::TYPE_NEW_TOKEN => {
                                            let len = cursor.varint().expect("token length");
                                            cursor.data(len).expect("token bytes");
                                        }
                                        frame::TYPE_NEW_CONNECTION_ID => {
                                            cursor.skip().expect("CID sequence");
                                            cursor.skip().expect("CID floor");
                                            let len = usize::from(
                                                cursor.array::<1>().expect("CID length")[0],
                                            );
                                            cursor.bytes(len, len).expect("CID bytes");
                                            cursor.array::<16>().expect("reset token");
                                        }
                                        frame::TYPE_RETIRE_CONNECTION_ID => {
                                            assert_eq!(cid, [0x59, destination, 0, 0, 0, 0, 0, 0]);
                                            let sequence =
                                                cursor.varint().expect("retired sequence").get();
                                            assert_eq!(sequence, expected);
                                            retired.push(sequence);
                                        }
                                        value => assert_eq!(
                                            value,
                                            frame::TYPE_PADDING,
                                            "unexpected frame"
                                        ),
                                    }
                                    rest = cursor.rest();
                                }
                                let mut ack = vec![frame::TYPE_ACK];
                                VarInt::new(number)
                                    .expect("received packet number")
                                    .encode(&mut ack)
                                    .expect("ACK largest");
                                ack.extend_from_slice(&[0, 0, 0]);
                                let wire = peer.packet(&ack).expect("retirement ACK");
                                assert_eq!(
                                    active.send_to(&wire, remote).expect("retirement ACK send"),
                                    wire.len(),
                                );
                            }
                            let mut turn = app.turn_wall().expect("native retirement settlement");
                            let settled = if let Some((mut endpoint, step)) = turn.step() {
                                let now = step.now();
                                assert!(!timeout.is_due(now), "retirement deadline");
                                assert!(endpoint.handler().errors.is_empty());
                                !retired.is_empty()
                                    && endpoint.with_conn(now, handle, |connection| {
                                        let conn = connection.expect("same live connection");
                                        let view = conn.view();
                                        assert!(view.is_ready());
                                        view.unacked(Epoch::Application) == 0
                                    })
                            } else {
                                false
                            };
                            if settled {
                                let _ = turn.finish().expect("finish retirement settlement");
                                break;
                            }
                            turn.wait_wall(Duration::from_millis(10))
                                .expect("native retirement wait");
                        }
                    }
                    stop.fire().expect("shutdown");
                    app.run_for(TIMEOUT).map(|_| ())
                })
                .expect("native session retirement")
                .expect("native retirement application");
            },
            &mut teardown,
        )
        .as_ref()
        .map_err(|error| error.cause())
        .expect("native driver retirement");
    teardown
        .verify()
        .expect("retirement completion and cancellation");
}
