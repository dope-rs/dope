pub mod common;

use common::{
    peer, recovery,
    suite::mux::{Reject, install},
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

#[global_allocator]
static ALLOCATOR: Tracker = Tracker::new();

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
fn reject_reuses_slot() {
    {
        let (warm, _) = peer::raw(0x7a).expect("initialize identity");
        drop(warm.server().expect("initialize native TLS configuration"));
    }
    let (_, total) = Tracker::activity(|| {
        let (key, _) = peer::raw(0x7a).expect("server identity");
        let plan = server::Plan::<0, receive::Copied>::new(
            common::retry::BIND,
            key.server().expect("server TLS"),
            Options::default(),
            ENDPOINT,
        )
        .expect("one connection slot");
        let settings = Needs::from_tree(plan.as_ref())
            .expect("endpoint claim")
            .apply_exact(Config::driver(settings::Datagram::new(
                settings::Buffers::try_from(32_u32).expect("receive slots"),
                Len::try_from(ENDPOINT.packet_buffer_bytes).expect("receive capacity"),
            )))
            .expect("native resources");
        let socket = Socket::bind(common::retry::BIND).expect("peer socket");
        let initial = install::initial(&[0x31; 8], &[0x42; 8]).expect("Initial");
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
                    let endpoint = plan
                        .bind(
                            Reject {
                                attempts: Vec::with_capacity(2),
                                closed: Vec::with_capacity(1),
                                certificates: 0,
                            },
                            core.driver(),
                        )
                        .expect("rejecting endpoint");
                    let remote = endpoint.local_addr();
                    let mut completion = session::Completion::new();
                    core.with_quiesce(&mut completion, endpoint, TIMEOUT, |app| {
                        let bound: Bound<Span> = TIMEOUT.into();
                        let (first, rejected) = Tracker::activity(|| {
                            assert_eq!(
                                socket.send_to(&initial, remote).expect("first Initial"),
                                initial.len()
                            );
                            loop {
                                let mut turn = app.turn(bound).expect("rejected input turn");
                                let first = turn.step().and_then(|(endpoint, _)| {
                                    if endpoint.handler().attempts.len() != 1 {
                                        return None;
                                    }
                                    assert_eq!(endpoint.len(), 0);
                                    assert!(endpoint.handler().closed.is_empty());
                                    let first = endpoint.handler().attempts[0];
                                    assert!(endpoint.inspect(first).is_none());
                                    Some(first)
                                });
                                if let Some(first) = first {
                                    let _ = turn.finish().expect("rejection settlement");
                                    break first;
                                }
                                turn.wait(bound, Duration::from_millis(10))
                                    .expect("rejection wait");
                            }
                        });
                        assert_eq!(rejected.allocations, rejected.deallocations);
                        assert_eq!(rejected.allocated_bytes, rejected.deallocated_bytes);
                        assert_eq!(
                            socket.send_to(&initial, remote).expect("same Initial"),
                            initial.len()
                        );
                        let second = loop {
                            let mut turn = app.turn(bound).expect("replacement turn");
                            let second = turn.step().and_then(|(mut endpoint, step)| {
                                let second = endpoint.sole()?;
                                assert_eq!(second.index(), first.index());
                                assert_eq!(second.generation(), first.generation() + 1);
                                assert_eq!(endpoint.handler().attempts, [first, second]);
                                assert!(endpoint.inspect(first).is_none());
                                assert_eq!(endpoint.try_close(step.now(), second), Ok(()));
                                assert_eq!(
                                    endpoint.try_close(step.now(), second),
                                    Err(errors::Access::Closed)
                                );
                                Some(second)
                            });
                            if let Some(second) = second {
                                turn.wait(bound, Duration::from_millis(10))
                                    .expect("close progress");
                                break second;
                            }
                            turn.wait(bound, Duration::from_millis(10))
                                .expect("replacement wait");
                        };
                        loop {
                            let mut turn = app.turn(bound).expect("retirement turn");
                            let retired = turn.step().is_some_and(|(endpoint, _)| {
                                if endpoint.handler().closed.is_empty() {
                                    return false;
                                }
                                assert!(matches!(
                                    endpoint.handler().closed.as_slice(),
                                    [(closed, app)] if *closed == second && app == b"connection"
                                ));
                                assert_eq!(endpoint.handler().certificates, 0);
                                true
                            });
                            if retired {
                                let _ = turn.finish().expect("retirement settlement");
                                break;
                            }
                            turn.wait(bound, Duration::from_millis(10))
                                .expect("retirement wait");
                        }
                        stop.fire().expect("shutdown");
                        app.run_for(TIMEOUT).map(|_| ())
                    })
                    .expect("native retirement")
                    .expect("application");
                },
                &mut teardown,
            )
            .as_ref()
            .map_err(|error| error.cause())
            .expect("driver retirement");
        teardown.verify().expect("native receive retires once");
    });
    assert_eq!(total.allocations, total.deallocations);
    assert_eq!(total.allocated_bytes, total.deallocated_bytes);
}
