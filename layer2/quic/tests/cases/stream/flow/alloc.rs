use crate::assert_live;
use crate::common::suite::drive::{Step, WAIT, once, wait_for};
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
                    let id = once(app, bound, WAIT, |mut turn| {
                        assert_live(turn.server(), server, |mut conn| {
                            let stream = conn.sender().open_uni().expect("held receive stream");
                            conn.sender()
                                .send(stream, b"held receive")
                                .expect("12-byte stream credit");
                            conn.sender().finish(stream).expect("held payload FIN");
                            stream.id()
                        })
                    })
                    .expect("held payload");
                    wait_for(app, bound, WAIT, |Step(mut peers, step)| {
                        let (_, _, sender) = peers.server.inspect(server).expect("server");
                        if sender.send().charge().wire_bytes == 0 {
                            let (buffer, activity) = assert_live(
                                peers.client.connections(step.now()),
                                client,
                                |mut conn| {
                                    let stream = conn
                                        .registry()
                                        .resolve_recv(id)
                                        .expect("held receive identity");
                                    let sample = Tracker::begin();
                                    let held = conn
                                        .receiver()
                                        .hold(stream)
                                        .expect("delivered 12-byte owner");
                                    let (buffer, credit) = held.into_parts();
                                    let credit = credit.release_conn(&mut conn);
                                    credit.release(&mut conn);
                                    let activity = sample.finish();
                                    (buffer, activity)
                                },
                            );
                            assert_eq!(buffer, b"held receive");
                            assert_eq!(
                                activity.allocations, 0,
                                "held receive allocation size {}",
                                activity.allocated_bytes,
                            );
                            return true;
                        }
                        false
                    })
                    .expect("held payload ACK");
                } else {
                    once(app, bound, WAIT, |mut turn| {
                        assert_live(turn.client(), client, |mut conn| {
                            let active = conn.sender().open_bidi().expect("active stream");
                            let retry = conn.sender().open_bidi().expect("retry stream");
                            let [first, next] = [0x71, 0x72].map(|byte| {
                                send::Buffer::inline(&[byte]).expect("one-byte inline input")
                            });
                            assert!(matches!(
                                conn.sender().try_send(active.send(), first),
                                SendOutcome::Accepted
                            ));
                            let SendOutcome::Blocked(owner) =
                                conn.sender().try_send(retry.send(), next)
                            else {
                                panic!("one-byte budget must retain the retry owner");
                            };
                            let sample = Tracker::begin();
                            conn.sender()
                                .reset(active.send(), Code::from_u8(0x73), &mut ())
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
                    })
                    .expect("send budget");
                }
            },
        )
        .expect("native application");
    }
}
