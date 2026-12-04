use crate::common::{runtime::gso, suite::peers::config::Parameters as _};
use dope_quic::{
    conn::{
        life::options::Options,
        stream::{SendOutcome, event::Item},
    },
    errors::Code,
    stream::send,
};
use dope_test::alloc::Tracker;
use std::time::Duration;

#[test]
fn credit_has_no_alloc() {
    for retained in [true, false] {
        let srv_opts = if retained {
            Options::try_steady()
        } else {
            Options::try_credit()
        }
        .expect("original server options");
        let cli_opts = if retained {
            Options::try_steady()
        } else {
            Options::try_credit()
        }
        .expect("original client options");
        gso::Pair::try_run(
            srv_opts,
            cli_opts,
            Duration::from_secs(5),
            |app, server, client, bound| {
                if retained {
                    let id = loop {
                        let mut turn = app.turn(bound).expect("held payload turn");
                        if let Some((mut peers, step)) = turn.step() {
                            let id = peers.server.connections(step.now()).run(server, |conn| {
                                let (_, mut conn) = conn.expect("server access");
                                let stream = conn.sender().open_uni().expect("held receive stream");
                                conn.sender().send(stream, b"held receive")
                                    .expect("12-byte stream credit");
                                conn.sender().finish(stream).expect("held payload FIN");
                                stream.id()
                            });
                            let _ = turn.finish().expect("finish held payload");
                            break id;
                        }
                        turn.wait(bound, Duration::from_millis(10))
                            .expect("held payload wait");
                    };
                    loop {
                        let mut turn = app.turn(bound).expect("held payload ACK turn");
                        if let Some((mut peers, step)) = turn.step() {
                            let (_, _, sender) = peers.server.inspect(server).expect("server");
                            if sender.send().charge().wire_bytes == 0 {
                                let (buffer, activity) =
                                    peers.client.connections(step.now()).run(client, |conn| {
                                        let (_, mut conn) = conn.expect("client access");
                                        let stream =
                                            conn.registry().resolve_recv(id).expect("held receive identity");
                                        let sample = Tracker::begin();
                                        let held =
                                            conn.receiver().hold(stream).expect("delivered 12-byte owner");
                                        let (buffer, credit) = held.into_parts();
                                        let credit = credit.release_conn(&mut conn);
                                        credit.release(&mut conn);
                                        let activity = sample.finish();
                                        (buffer, activity)
                                    });
                                assert_eq!(buffer, b"held receive");
                                assert_eq!(
                                    activity.allocations, 0,
                                    "held receive allocation size {}",
                                    activity.allocated_bytes,
                                );
                                let _ = turn.finish().expect("finish held credit");
                                break;
                            }
                        }
                        turn.wait(bound, Duration::from_millis(10))
                            .expect("held payload ACK wait");
                    }
                } else {
                    loop {
                        let mut turn = app.turn(bound).expect("send budget turn");
                        if let Some((mut peers, step)) = turn.step() {
                            peers.client.connections(step.now()).run(client, |conn| {
                                let (_, mut conn) = conn.expect("client access");
                                let active = conn.sender().open_bidi().expect("active stream");
                                let retry = conn.sender().open_bidi().expect("retry stream");
                                let [first, next] = [0x71, 0x72].map(|byte| {
                                    send::Buffer::inline(&[byte]).expect("one-byte inline input")
                                });
                                assert!(matches!(
                                    conn.sender().try_send(active.send(), first),
                                    SendOutcome::Accepted
                                ));
                                let SendOutcome::Blocked(owner) = conn.sender().try_send(retry.send(), next)
                                else {
                                    panic!("one-byte budget must retain the retry owner");
                                };
                                let sample = Tracker::begin();
                                conn.sender().reset(active.send(), Code::from_u8(0x73), &mut ())
                                    .expect("reset releases the active send budget");
                                assert!(matches!(conn.receiver().poll_event(), Some(Item::Writable)));
                                assert!(matches!(
                                    conn.sender().try_send(retry.send(), owner),
                                    SendOutcome::Accepted
                                ));
                                let activity = sample.finish();
                                assert_eq!(
                                    activity.allocations, 0,
                                    "send retry allocation size {}",
                                    activity.allocated_bytes,
                                );
                            });
                            let _ = turn.finish().expect("finish send budget");
                            break;
                        }
                        turn.wait(bound, Duration::from_millis(10))
                            .expect("send budget wait");
                    }
                }
            },
        )
        .expect("native application");
    }
}
