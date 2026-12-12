use crate::common::peer::udp;
use crate::common::{
    peer::{self, Initial},
    recovery,
    retry::{BIND, Events},
    suite::mux::Reject,
};
use dope::core::{
    driver::route::Id,
    executor::{
        drive::clock::{Bound, Span},
        session,
    },
    io::datagram::payload::Len,
};
use dope_quic::{
    conn::life::options::Options,
    errors,
    proto::cid::Rotation,
    runtime::{
        endpoint::{config::Config, server},
        receive,
    },
};
use dope_test::{
    alloc::Tracker,
    harness::{peer::udp::Socket, scenario::TIMEOUT},
};
use std::time::Duration;

const ENDPOINT: Config = Config {
    max_conns: 2,
    outgoing_capacity: 8,
    outgoing_bytes_capacity: 16 << 10,
    packet_buffer_slots: 8,
    packet_buffer_bytes: 2048,
    cid_rotation: Rotation::disabled(),
    opening_lifetime: None,
};

#[test]
fn reject_reuses_slot() {
    {
        let (warm, _) = peer::raw(0x7a).expect("initialize identity");
        drop(warm.server().expect("initialize native TLS configuration"));
    }
    let (_, total) = Tracker::activity(|| {
        let (key, _) = peer::raw(0x7a).expect("server identity");
        let plan = server::Plan::<0, receive::Copied>::new(
            BIND,
            key.server().expect("server TLS"),
            Options::default(),
            ENDPOINT,
        )
        .expect("two connection slots");
        let settings = Events::layout::<true>(
            32,
            Len::fixed::<{ ENDPOINT.packet_buffer_bytes }>(),
            plan.as_ref(),
        )
        .expect("native resources");
        let socket = Socket::bind(BIND).expect("peer socket");
        let initial = Initial::new(&[0x31; 8], &[0x42; 8], 0)
            .seal(&[0_u8; 1200])
            .expect("Initial");
        recovery::Teardown::new([Id::fixed::<0>()])
            .try_drive(settings, |core, stop, [d0], seeds| {
                let endpoint = plan
                    .bind(
                        Reject {
                            attempts: Vec::with_capacity(3),
                            closed: Vec::with_capacity(1),
                            certificates: 0,
                        },
                        core.driver(),
                        seeds.0,
                        d0,
                    )
                    .expect("rejecting endpoint");
                let remote = endpoint.local_addr();
                session::PROPAGATE
                    .run(core, endpoint, TIMEOUT, |app| {
                        let bound: Bound<Span> = TIMEOUT.into();
                        let ((), rejected) = Tracker::activity(|| {
                            for row in 0..ENDPOINT.max_conns {
                                udp::send(&socket, remote, &initial).expect("rejected Initial");
                                loop {
                                    let mut turn = app.turn(bound).expect("rejected input turn");
                                    if let Some((endpoint, _)) = turn.step()
                                        && let Some(&handle) = endpoint.handler().attempts.get(row)
                                    {
                                        assert_eq!(
                                            (handle.index(), handle.generation()),
                                            (row as u32, 0)
                                        );
                                        assert_eq!(endpoint.len(), 0);
                                        assert!(endpoint.handler().closed.is_empty());
                                        assert!(endpoint.inspect(handle).is_none());
                                        let _ = turn.finish().expect("rejection settlement");
                                        break;
                                    }
                                    turn.wait(bound, Duration::from_millis(10))
                                        .expect("rejection wait");
                                }
                            }
                        });
                        assert_eq!(rejected.allocations, rejected.deallocations);
                        assert_eq!(rejected.allocated_bytes, rejected.deallocated_bytes);
                        udp::send(&socket, remote, &initial).expect("same Initial");
                        let accepted = loop {
                            let mut turn = app.turn(bound).expect("replacement turn");
                            if let Some((mut endpoint, step)) = turn.step()
                                && let Some(handle) = endpoint.sole()
                            {
                                let attempts = &endpoint.handler().attempts;
                                let first = attempts[0];
                                assert_eq!(handle.index(), first.index());
                                assert_eq!(handle.generation(), first.generation() + 1);
                                assert_eq!(attempts[2..], [handle]);
                                assert!(endpoint.inspect(first).is_none());
                                assert_eq!(
                                    endpoint.connections(step.now()).try_close(handle),
                                    Ok(())
                                );
                                assert_eq!(
                                    endpoint.connections(step.now()).try_close(handle),
                                    Err(errors::Access::Closed)
                                );
                                turn.wait(bound, Duration::from_millis(10))
                                    .expect("close progress");
                                break handle;
                            }
                            turn.wait(bound, Duration::from_millis(10))
                                .expect("replacement wait");
                        };
                        loop {
                            let mut turn = app.turn(bound).expect("retirement turn");
                            if let Some((endpoint, _)) = turn.step()
                                && !endpoint.handler().closed.is_empty()
                            {
                                assert!(matches!(
                                    endpoint.handler().closed.as_slice(),
                                    [(closed, app)] if *closed == accepted && app == b"connection"
                                ));
                                assert_eq!(endpoint.handler().certificates, 0);
                                let _ = turn.finish().expect("retirement settlement");
                                break;
                            }
                            turn.wait(bound, Duration::from_millis(10))
                                .expect("retirement wait");
                        }
                        recovery::Teardown::try_finish(app, stop)
                    })
                    .expect("native retirement")
                    .expect("application");
            })
            .expect("QUIC driver and receive retirement");
    });
    assert_eq!(total.allocations, total.deallocations);
    assert_eq!(total.allocated_bytes, total.deallocated_bytes);
}
