pub mod common;

use common::{runtime::gso, suite::peers::config::Parameters as _};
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
fn native_credit_leaves_do_not_allocate() {
    for held_input in [true, false] {
        let server_options = if held_input {
            Options::try_steady()
        } else {
            Options::try_credit()
        }
        .expect("original server options");
        let client_options = if held_input {
            Options::try_steady()
        } else {
            Options::try_credit()
        }
        .expect("original client options");
        gso::run(
            server_options,
            client_options,
            Duration::from_secs(5),
            |app, server, client, bound| {
                if held_input {
                    let id = loop {
                        let mut turn = app.turn(bound).expect("held payload turn");
                        if let Some((mut endpoints, step)) = turn.step() {
                            let id = endpoints
                                .server
                                .with_conn(step.now(), server, |connection| {
                                    let mut conn = connection.expect("server access");
                                    let stream = conn.open_uni().expect("held receive stream");
                                    conn.send(stream, b"held receive")
                                        .expect("12-byte stream credit");
                                    conn.finish(stream).expect("held payload FIN");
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
                        if let Some((mut endpoints, step)) = turn.step() {
                            let (_, _, sender) = endpoints.server.inspect(server).expect("server");
                            if sender.stream_wire_bytes() == 0 {
                                let (buffer, activity) =
                                    endpoints
                                        .client
                                        .with_conn(step.now(), client, |connection| {
                                            let mut conn = connection.expect("client access");
                                            let stream = conn
                                                .resolve_recv(id)
                                                .expect("held receive identity");
                                            let sample = Tracker::begin();
                                            let held =
                                                conn.hold(stream).expect("delivered 12-byte owner");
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
                        if let Some((mut endpoints, step)) = turn.step() {
                            endpoints
                                .client
                                .with_conn(step.now(), client, |connection| {
                                    let mut conn = connection.expect("client access");
                                    let active = conn.open_bidi().expect("active stream");
                                    let retry = conn.open_bidi().expect("retry stream");
                                    let [first, next] = [0x71, 0x72].map(|byte| {
                                        send::Buffer::inline(&[byte])
                                            .expect("one-byte inline input")
                                    });
                                    assert!(matches!(
                                        conn.try_send(active.send(), first),
                                        SendOutcome::Accepted
                                    ));
                                    let SendOutcome::Blocked(owner) =
                                        conn.try_send(retry.send(), next)
                                    else {
                                        panic!("one-byte budget must retain the retry owner");
                                    };
                                    let sample = Tracker::begin();
                                    conn.reset(active.send(), Code::from_u8(0x73))
                                        .expect("reset releases the active send budget");
                                    assert!(matches!(conn.poll_event(), Some(Item::Writable)));
                                    assert!(matches!(
                                        conn.try_send(retry.send(), owner),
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

#[global_allocator]
static ALLOCATOR: Tracker = Tracker::new();
