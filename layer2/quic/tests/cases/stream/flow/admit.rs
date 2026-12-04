use crate::common::{peer::Config, runtime::gso};
use dope_quic::conn::life::options::{self, Options};
use dope_quic::{
    conn::stream::{Error, Event, SendOutcome, event::Item},
    errors::Code,
    stream::send::{self, admit},
};
use o3::buffer::resident;
use o3::buffer::{Residency as _, segments, storage};
use std::{convert::Infallible, time::Duration};

#[test]
fn admission_keeps_owners() {
    for (bytes, resident, parts) in [(8, 64, 4), (4, 64, 4), (10, 6, 8), (16, 8, 4)] {
        let srv_opts = Config::default().try_build().expect("server transport");
        let mut cli_opts: options::Config = Config::default()
            .try_build()
            .expect("client transport")
            .into();
        cli_opts.streams.max_send_bytes = bytes;
        cli_opts.streams.max_send_resident = resident;
        cli_opts.streams.send_segments = parts;
        let cli_opts = Options::try_from(cli_opts).expect("send budget");
        gso::Pair::try_run(
            srv_opts,
            cli_opts,
            Duration::from_secs(5),
            |app, server, client, bound| {
                if bytes == 8 {
                    let (id, parts) = loop {
                        let mut turn = app.turn(bound).expect("atomic admission turn");
                        if let Some((mut peers, step)) = turn.step() {
                            let owner = peers.client.connections(step.now()).run(client, |conn| {
                                let (_, mut conn) = conn.expect("client access");
                                let stream = conn.sender().open_bidi().expect("atomic-parts stream");
                                assert!(matches!(
                                    conn.sender().try_send(stream.send(), send::Buffer::Owned(vec![1; 4])),
                                    SendOutcome::Accepted
                                ));
                                let first = vec![2; 3];
                                let second = vec![3; 2];
                                let ptr_one = first.as_ptr();
                                let ptr_two = second.as_ptr();
                                let mut parts = (
                                    send::Buffer::Owned(first),
                                    Some(send::Buffer::Owned(second)),
                                    send::Boundary::More,
                                );
                                for _ in 0..2 {
                                    let admit::Outcome::Blocked { owner } =
                                        conn.sender().try_admit(stream.send(), parts)
                                    else {
                                        panic!("five-byte batch must remain blocked");
                                    };
                                    parts = owner;
                                }
                                assert!(matches!(&parts.0, send::Buffer::Owned(owner)
                            if owner.as_ptr() == ptr_one));
                                assert!(matches!(&parts.1, Some(send::Buffer::Owned(owner))
                            if owner.as_ptr() == ptr_two));
                                (stream.id(), parts)
                            });
                            let _ = turn.finish().expect("finish blocked admission");
                            break owner;
                        }
                        turn.wait(bound, Duration::from_millis(10))
                            .expect("admission wait");
                    };
                    loop {
                        let mut turn = app.turn(bound).expect("ACK wake turn");
                        if let Some((peers, _)) = turn.step() {
                            let count = peers
                                .client
                                .handler()
                                .streams
                                .iter()
                                .filter(|(handle, event)| {
                                    *handle == client && matches!(event, Event::Writable)
                                })
                                .count();
                            if count != 0 {
                                assert_eq!(count, 1);
                                let (_, _, view) = peers.client.inspect(client).expect("client");
                                assert_eq!(view.send().charge().wire_bytes, 0);
                                assert_eq!(view.send().resident(), 0);
                                assert_eq!(view.send().charge().segments, 0);
                                let _ = turn.finish().expect("finish ACK wake");
                                break;
                            }
                        }
                        turn.wait(bound, Duration::from_millis(10))
                            .expect("ACK wake wait");
                    }
                    loop {
                        let mut turn = app.turn(bound).expect("atomic retry turn");
                        if let Some((mut peers, step)) = turn.step() {
                            peers.client.connections(step.now()).run(client, |conn| {
                                let (_, mut conn) = conn.expect("client access");
                                let send = conn.registry().resolve_send(id).expect("same send direction");
                                let admit::Outcome::Admitted(admitted) =
                                    conn.sender().try_admit(send, parts)
                                else {
                                    panic!("unchanged batch must be admitted after ACK");
                                };
                                admitted.commit();
                                assert!(conn.view().output().lifecycle.state.is_ready());
                            });
                            assert!(
                                peers
                                    .server
                                    .inspect(server)
                                    .expect("server")
                                    .2
                                    .output()
                                    .lifecycle
                                    .state
                                    .is_ready()
                            );
                            let _ = turn.finish().expect("finish atomic retry");
                            break;
                        }
                        turn.wait(bound, Duration::from_millis(10))
                            .expect("atomic retry wait");
                    }
                } else {
                    loop {
                        let mut turn = app.turn(bound).expect("local admission turn");
                        if let Some((mut peers, step)) = turn.step() {
                            peers.client.connections(step.now()).run(client, |conn| {
                                let (_, mut conn) = conn.expect("client access");
                                if bytes == 4 {
                                    let old = conn.sender().open_bidi().expect("budget owner stream");
                                    let retry = conn.sender().open_bidi().expect("retry stream");
                                    assert!(matches!(
                                        conn.sender().try_send(old.send(), send::Buffer::Owned(vec![1; 4])),
                                        SendOutcome::Accepted
                                    ));
                                    let owner = vec![2];
                                    let pointer = owner.as_ptr();
                                    let SendOutcome::Blocked(send::Buffer::Owned(owner)) =
                                        conn.sender().try_send(retry.send(), send::Buffer::Owned(owner))
                                    else {
                                        panic!("one byte must remain blocked");
                                    };
                                    assert_eq!(owner.as_ptr(), pointer);
                                    assert_eq!(conn.view().send().charge().wire_bytes, 4);
                                    assert_eq!(conn.view().send().resident(), 4);
                                    assert_eq!(conn.view().send().charge().segments, 1);
                                    conn.sender().reset(old.send(), Code::from_u8(0x51), &mut ())
                                        .expect("reset owner");
                                    assert_eq!(conn.view().send().charge().wire_bytes, 0);
                                    assert_eq!(conn.view().send().resident(), 0);
                                    assert_eq!(conn.view().send().charge().segments, 0);
                                    assert!(matches!(conn.receiver().poll_event(), Some(Item::Writable)));
                                    assert!(conn.receiver().poll_event().is_none());
                                    assert!(matches!(
                                        conn.sender().try_send(retry.send(), send::Buffer::Owned(owner)),
                                        SendOutcome::Accepted
                                    ));
                                } else if bytes == 10 {
                                    let wire = conn.sender().open_bidi().expect("wire owner stream");
                                    let held = conn.sender().open_bidi().expect("resident owner stream");
                                    let res_try = conn.sender().open_bidi().expect("resident retry stream");
                                    let wire_try = conn.sender().open_bidi().expect("wire retry stream");
                                    let inline =
                                        send::Buffer::inline(&[0x11; 2]).expect("inline owner");
                                    assert!(matches!(
                                        conn.sender().try_send(wire.send(), inline),
                                        SendOutcome::Accepted
                                    ));
                                    assert!(matches!(
                                        conn.sender().try_send(
                                            held.send(),
                                            send::Buffer::Owned(vec![0x22; 6])
                                        ),
                                        SendOutcome::Accepted
                                    ));
                                    let mut backing = vec![0x33; 6];
                                    let pointer = backing.as_ptr();
                                    let retained = storage::Shared::try_from(&mut backing)
                                        .expect("shared backing")
                                        .project(0..2)
                                        .expect("retained range");
                                    let retained = segments::raw::Data::<'_, (), Infallible>::new(
                                        storage::Shared::<resident::State<'_>>::from(retained),
                                    )
                                    .expect("positive retained input");
                                    let SendOutcome::Blocked(send::Buffer::Retained(retained)) =
                                        conn.sender().try_send(
                                            res_try.send(),
                                            send::Buffer::Retained(retained),
                                        )
                                    else {
                                        panic!("resident-bound owner must block");
                                    };
                                    let inline =
                                        send::Buffer::inline(&[0x44; 8]).expect("inline retry");
                                    let SendOutcome::Blocked(inline) =
                                        conn.sender().try_send(wire_try.send(), inline)
                                    else {
                                        panic!("wire-bound owner must block");
                                    };
                                    assert_eq!(retained.front().into_storage().as_ptr(), pointer);
                                    assert!(conn.receiver().poll_event().is_none());
                                    conn.sender().reset(wire.send(), Code::from_u8(0x61), &mut ())
                                        .expect("reset wire owner");
                                    assert!(matches!(conn.receiver().poll_event(), Some(Item::Writable)));
                                    assert!(conn.receiver().poll_event().is_none());
                                    let SendOutcome::Blocked(send::Buffer::Retained(retained)) =
                                        conn.sender().try_send(
                                            res_try.send(),
                                            send::Buffer::Retained(retained),
                                        )
                                    else {
                                        panic!("resident retry must rearm");
                                    };
                                    let SendOutcome::Blocked(inline) =
                                        conn.sender().try_send(wire_try.send(), inline)
                                    else {
                                        panic!("wire retry must remain blocked");
                                    };
                                    assert_eq!(retained.front().into_storage().as_ptr(), pointer);
                                    assert!(conn.receiver().poll_event().is_none());
                                    conn.sender().reset(held.send(), Code::from_u8(0x62), &mut ())
                                        .expect("reset resident owner");
                                    assert!(matches!(conn.receiver().poll_event(), Some(Item::Writable)));
                                    assert!(conn.receiver().poll_event().is_none());
                                    assert!(matches!(
                                        conn.sender().try_send(
                                            res_try.send(),
                                            send::Buffer::Retained(retained)
                                        ),
                                        SendOutcome::Accepted
                                    ));
                                    assert!(matches!(
                                        conn.sender().try_send(wire_try.send(), inline),
                                        SendOutcome::Accepted
                                    ));
                                } else {
                                    let stream = conn.sender().open_bidi().expect("resident-limit stream");
                                    let mut backing = vec![0x5a; 64];
                                    let pointer = backing.as_ptr();
                                    let retained = storage::Shared::try_from(&mut backing)
                                        .expect("shared backing")
                                        .project(0..1)
                                        .expect("retained range");
                                    let retained = segments::raw::Data::<'_, (), Infallible>::new(
                                        storage::Shared::<resident::State<'_>>::from(retained),
                                    )
                                    .expect("positive retained input");
                                    let SendOutcome::Failed {
                                        owner: send::Buffer::Retained(owner),
                                        error: Error::ValueOutOfRange,
                                    } = conn
                                        .sender().try_send(stream.send(), send::Buffer::Retained(retained))
                                    else {
                                        panic!("resident oversize must return its owner");
                                    };
                                    assert_eq!(owner.front().into_storage().as_ptr(), pointer);
                                    assert_eq!(owner.len().get(), 1);
                                    assert_eq!(owner.resident(), 64);
                                    assert_eq!(conn.view().send().charge().wire_bytes, 0);
                                    assert_eq!(conn.view().send().resident(), 0);
                                    assert_eq!(conn.view().send().charge().segments, 0);
                                    conn.sender().reset(stream.send(), Code::from_u8(0x63), &mut ())
                                        .expect("reset empty stream");
                                    assert!(conn.receiver().poll_event().is_none());
                                }
                            });
                            let _ = turn.finish().expect("finish local admission");
                            break;
                        }
                        turn.wait(bound, Duration::from_millis(10))
                            .expect("local admission wait");
                    }
                }
            },
        )
        .expect("native application");
    }
}
