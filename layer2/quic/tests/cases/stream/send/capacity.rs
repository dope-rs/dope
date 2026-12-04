use crate::common::{peer::Config, runtime::gso, suite::owners::Capture};
use dope_quic::conn::life::options::{self, Options};
use dope_quic::{
    conn::stream::{Error, Event, SendOutcome, abandon},
    errors::{
        Code,
        detail::{Plan, Slot},
    },
    stream::send::{self, admit},
    wire::stream::{Direction, Id},
};
use std::time::Duration;

#[test]
fn full_terminal_cause() {
    for cause in [
        admit::Cause::Finished,
        admit::Cause::Reset,
        admit::Cause::Retired,
    ] {
        let config = Config::default();
        let mut client: options::Config = config.try_build().expect("client options").into();
        client.streams.max_send_bytes = 64;
        client.streams.max_send_resident = 64;
        client.streams.send_segments = 2;
        let client = Options::try_from(client).expect("send budgets");
        gso::Pair::try_run(
            config.try_build().expect("server options"),
            client,
            Duration::from_secs(5),
            |app, _, client, bound| {
                let mut terminal = None;
                loop {
                    let mut turn = app.turn(bound).expect("terminal send turn");
                    if let Some((mut peers, step)) = turn.step() {
                        let done = peers
                            .client.connections(step.now()).run(client, |conn| {
                                let (_, mut conn) = conn.expect("client access");
                                let id = if cause == admit::Cause::Retired {
                                    let Some(id) = terminal else {
                                        let handle = conn
                                            .sender().open_handle(Direction::Bidi)
                                            .expect("local stream");
                                        handle.try_attach(&mut conn).expect("retain binding");
                                        let parts =
                                            (send::Buffer::Owned(vec![1]), None, send::Boundary::End);
                                        let admitted = match conn.sender().try_write(handle, parts) {
                                            admit::Outcome::Admitted(value) => Some(value),
                                            _ => None,
                                        }
                                        .expect("local FIN admission");
                                        admitted.commit();
                                        terminal = Some(handle.id());
                                        return false;
                                    };
                                    if !conn.view().try_done(id).expect("terminal direction") {
                                        return false;
                                    }
                                    let handle = conn.registry().handle(id).expect("retained binding");
                                    let send = conn.registry().resolve_send(id).expect("retired send");
                                    assert_eq!(
                                        conn.sender().send(send, b"late"),
                                        Err(Error::Discarded(cause))
                                    );
                                    assert_eq!(conn.sender().send(send, &[]), Ok(()));
                                    conn.sender().finish(send).expect("retired finish is inert");
                                    assert!(!conn.view().try_open(id).expect("send direction"));
                                    conn.sender().try_prepare(handle).expect("retired send");
                                    let parts =
                                        (send::Buffer::Owned(vec![2]), None, send::Boundary::End);
                                    let discard = match conn.sender().try_write(handle, parts) {
                                        admit::Outcome::Discarded(value) => Some(value),
                                        _ => None,
                                    }
                                    .expect("retired owner with spare budget");
                                    assert_eq!(discard.cause(), cause);
                                    discard.commit();
                                    let mut released = Vec::new();
                                    conn.sender().try_reset(handle, Code::ZERO, &mut Capture(&mut released))
                                        .expect("retired reset");
                                    assert!(released.is_empty());
                                    id
                                } else {
                                    let stream = conn.sender().open_bidi().expect("terminal stream");
                                    if cause == admit::Cause::Reset {
                                        conn.sender().reset(stream.send(), Code::ZERO, &mut ()).expect("reset");
                                    } else {
                                        conn.sender().finish(stream.send()).expect("FIN");
                                    }
                                    stream.id()
                                };
                                let busy = conn.sender().open_bidi().expect("busy stream");
                                assert!(matches!(
                                    conn.sender().try_send(busy.send(), send::Buffer::Owned(vec![1; 64])),
                                    SendOutcome::Accepted
                                ));
                                let stream = conn.registry().resolve_send(id).expect("terminal direction");
                                assert_eq!(
                                    conn.view()
                                        .try_done(id)
                                        .expect("terminal direction"),
                                    cause == admit::Cause::Retired
                                );
                                assert_eq!(
                                    conn.sender().send(stream, b"late"),
                                    Err(Error::Discarded(cause))
                                );
                                assert!(matches!(
                                    conn.sender().try_send(stream, send::Buffer::Owned(vec![2; 4])),
                                    SendOutcome::Accepted
                                ));
                                let discard =
                                    match conn.sender().try_admit(stream, send::Buffer::Owned(vec![3; 4])) {
                                        admit::Outcome::Discarded(discard) => Some(discard),
                                        _ => None,
                                    }
                                    .expect("terminal disposition");
                                assert!(matches!(discard.get(), send::Buffer::Owned(bytes) if bytes.as_slice() == [3; 4]));
                                assert_eq!(discard.cause(), cause);
                                discard.commit();
                                let handle = conn.registry().handle(id).expect("terminal resident");
                                let discard =
                                    match conn.sender().try_write(handle, send::Buffer::Owned(vec![4; 4])) {
                                        admit::Outcome::Discarded(discard) => Some(discard),
                                        _ => None,
                                    }
                                    .expect("resident terminal disposition");
                                assert!(matches!(discard.get(), send::Buffer::Owned(bytes) if bytes.as_slice() == [4; 4]));
                                assert_eq!(discard.cause(), cause);
                                discard.commit();
                                assert_eq!(conn.view().send().charge().resident_bytes, 64);
                                true
                            });
                        if done {
                            let _ = turn.finish().expect("finish terminal send");
                            break;
                        }
                    }
                    turn.wait(bound, Duration::from_millis(10))
                        .expect("terminal send wait");
                }
            },
        )
        .expect("native terminal send");
    }
}

#[test]
fn implicit_send_capacity() {
    let mut config = Config::new(1 << 20, 1 << 20, 2, 0);
    config.local = Some([0, 0]);
    gso::Pair::try_run(
        config.try_build().expect("two resident slots"),
        Config::default().try_build().expect("client options"),
        Duration::from_secs(5),
        |app, server, client, bound| {
            for index in 0..2 {
                let id = loop {
                    let mut turn = app.turn(bound).expect("peer FIN turn");
                    if let Some((mut peers, step)) = turn.step() {
                        let id = peers.client.connections(step.now()).run(client, |conn| {
                            let (_, mut conn) = conn.expect("client access");
                            let stream = conn.sender().open_bidi().expect("peer credit");
                            conn.sender().finish(stream.send()).expect("peer FIN");
                            stream.id()
                        });
                        let _ = turn.finish().expect("finish peer FIN");
                        break id;
                    }
                    turn.wait(bound, Duration::from_millis(10)).expect("peer FIN wait");
                };
                loop {
                    let mut turn = app.turn(bound).expect("response FIN turn");
                    if let Some((mut peers, step)) = turn.step() {
                        if peers.server.handler().streams.iter().any(
                            |(handle, event)| *handle == server && matches!(event, Event::Readable { id: actual } if *actual == id)
                        ) {
                            peers.server.connections(step.now()).run(server, |conn| {
                                let (_, mut conn) = conn.expect("server access");
                                if index == 0 {
                                    let handle = conn.registry().handle(id).expect("old resident");
                                    handle.try_attach(&mut conn).expect("retain old binding");
                                }
                                let stream = conn.registry().resolve_bidi(id).expect("received stream");
                                let (held, eof) = conn.receiver().hold_eof(stream.receive());
                                assert!(held.is_none());
                                assert!(eof);
                                conn.sender().finish(stream.send()).expect("response FIN");
                            });
                            let _ = turn.finish().expect("finish response FIN");
                            break;
                        }
                    }
                    turn.wait(bound, Duration::from_millis(10)).expect("response FIN wait");
                }
                loop {
                    let mut turn = app.turn(bound).expect("FIN acknowledgement turn");
                    if let Some((mut peers, step)) = turn.step() {
                        let complete = peers.client.connections(step.now()).run(client, |conn| {
                            let (_, mut conn) = conn.expect("client access");
                            let recv = conn.registry().resolve_recv(id).expect("response direction");
                            let (held, eof) = conn.receiver().hold_eof(recv);
                            assert!(held.is_none());
                            eof && conn.view().try_done(id).expect("client send direction")
                        });
                        if complete && peers.server.inspect(server).expect("server").2.try_done(id).expect("response send direction") {
                            let _ = turn.finish().expect("finish FIN acknowledgement");
                            break;
                        }
                    }
                    turn.wait(bound, Duration::from_millis(10)).expect("FIN acknowledgement wait");
                }
            }
            let mut opened = None;
            let (low, high) = loop {
                let mut turn = app.turn(bound).expect("replacement open turn");
                if let Some((mut peers, step)) = turn.step() {
                    let pair = peers.client.connections(step.now()).run(client, |conn| {
                        let (_, mut conn) = conn.expect("client access");
                        let low = match opened {
                            Some(id) => id,
                            None => match conn.sender().open_bidi() {
                                Ok(stream) => { opened = Some(stream.id()); stream.id() }
                                Err(Error::PeerLimit) => return None,
                                Err(error) => panic!("lower stream: {error:?}"),
                            }
                        };
                        let high = match conn.sender().open_bidi() {
                            Ok(stream) => stream,
                            Err(Error::PeerLimit) => return None,
                            Err(error) => panic!("higher stream: {error:?}"),
                        };
                        conn.sender().send(high.send(), &[1]).expect("higher stream");
                        Some((low, high.id()))
                    });
                    if let Some(pair) = pair {
                        let _ = turn.finish().expect("finish replacement open");
                        break pair;
                    }
                }
                turn.wait(bound, Duration::from_millis(10)).expect("replacement open wait");
            };
            assert_eq!((low.get(), high.get()), (8, 12));
            loop {
                let mut turn = app.turn(bound).expect("implicit capacity turn");
                if let Some((mut peers, step)) = turn.step() {
                    if peers.server.handler().streams.iter().any(
                        |(handle, event)| *handle == server && matches!(event, Event::Readable { id: actual } if *actual == high)
                    ) {
                        peers.server.connections(step.now()).run(server, |conn| {
                            let (_, mut conn) = conn.expect("server access");
                            let low = conn.registry().resolve_send(low).expect("implicit peer stream");
                            assert_eq!(conn.sender().send(low, &[2]), Err(Error::Capacity));
                            assert_eq!(conn.sender().finish(low), Err(Error::Capacity));
                            assert_eq!(conn.sender().reset(low, Code::ZERO, &mut ()), Err(Error::Capacity));
                            let mut released = Vec::new();
                            assert!(matches!(
                                conn.sender().abandon_with(low, Code::ZERO, &mut Capture(&mut released)),
                                Err(abandon::Error::Plan(Plan::Capacity { slot: Slot::Resident, needed: 1, available: 0 }))
                            ));
                            assert!(released.is_empty());
                            assert!(conn.view().try_open(low.id()).expect("implicit direction"));
                            let owner = vec![3; 64];
                            let pointer = owner.as_ptr();
                            let owner = match conn.sender().try_send(low, send::Buffer::Owned(owner)) {
                                SendOutcome::Failed { owner, error } => {
                                    assert_eq!(error, Error::Capacity);
                                    Some(owner)
                                }
                                _ => None,
                            }.expect("unchanged rejected owner");
                            assert!(matches!(&owner, send::Buffer::Owned(bytes) if bytes.as_ptr() == pointer));
                            let owner = match conn.sender().try_admit(low, owner) {
                                admit::Outcome::Failed { owner, error } => {
                                    assert_eq!(error, Error::Capacity);
                                    Some(owner)
                                }
                                _ => None,
                            }.expect("unchanged admission owner");
                            assert!(matches!(&owner, send::Buffer::Owned(bytes) if bytes.as_ptr() == pointer));
                            assert_eq!(conn.view().send().charge().wire_bytes, 0);
                            assert_eq!(conn.view().send().resident(), 0);
                            let handle = conn.registry().handle(Id::ZERO).expect("retained old binding");
                            handle.try_release(&mut conn).expect("release old binding");
                            assert!(matches!(conn.sender().try_send(low, owner), SendOutcome::Accepted));
                        });
                        let _ = turn.finish().expect("finish implicit capacity");
                        break;
                    }
                }
                turn.wait(bound, Duration::from_millis(10)).expect("implicit capacity wait");
            }
            let mut received = Vec::new();
            loop {
                let mut turn = app.turn(bound).expect("retry receive turn");
                if let Some((mut peers, step)) = turn.step() {
                    peers.client.connections(step.now()).run(client, |conn| {
                        let (_, mut conn) = conn.expect("client access");
                        let recv = conn.registry().resolve_recv(low).expect("retry direction");
                        while let Some(held) = conn.receiver().hold(recv) {
                            received.extend_from_slice(&held.release(&mut conn));
                        }
                    });
                    assert!(received.len() <= 64);
                    assert!(received.iter().all(|&byte| byte == 3));
                    if received.len() == 64 {
                        let _ = turn.finish().expect("finish retry receive");
                        break;
                    }
                }
                turn.wait(bound, Duration::from_millis(10)).expect("retry receive wait");
            }
        },
    ).expect("native implicit capacity");
}
