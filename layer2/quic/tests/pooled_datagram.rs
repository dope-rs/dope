pub mod common;

use common::{
    peer, recovery,
    runtime::pooled::{App, Peer},
    suite::peers::tls,
};
use dope::{
    core::{
        driver::{life::domain, route::Id, settings, storage},
        executor::{
            drive::clock::{Bound, Span},
            session,
        },
        io::datagram::payload::Len,
    },
    runtime::shutdown,
};
use dope_quic::{
    conn::{life::options::Options, output::transmit::Admission, stream::event::Item},
    errors::SendFailure,
    proto::{
        cid,
        datagram::{Arena, Error},
        param,
    },
    runtime::{
        endpoint::{client, config::Config, server},
        receive,
    },
};
use dope_test::harness::scenario::TIMEOUT;
use settings::claim::Needs;
use std::{num::NonZero, time::Duration};

const PAYLOAD: &[u8] = b"one arena slot from FEC to kernel completion";

#[test]
fn slot_returns() {
    let (signing, key) = peer::raw(0x39).expect("raw identity");
    let identity = signing.server().expect("server TLS");
    let params = param::Set::builder()
        .initial_data(1)
        .stream_uni(1)
        .uni_count(1)
        .idle_ms(30_000)
        .datagram(Some(65_535))
        .try_build()
        .expect("original flow and datagram parameters");
    let options = Options::builder()
        .params(params.clone())
        .recv_parts(1)
        .local_uni(1)
        .max_pmtu(1200)
        .try_build()
        .expect("one-byte server flow");
    let client_options = Options::builder()
        .params(params)
        .recv_parts(1)
        .local_uni(1)
        .max_pmtu(1200)
        .try_build()
        .expect("one-byte client flow");
    let arena = Arena::try_new(1, 1200).expect("packet arena");
    let large = Arena::try_new(1, 8192).expect("large packet arena");
    let (source, stop) = shutdown::Pair::new().expect("shutdown pair").split();
    let srv_plan = server::Plan::<0, receive::Copied>::new(
        common::retry::BIND,
        identity,
        options,
        Config {
            cid_rotation: cid::Rotation::from_nanos(
                NonZero::<u64>::MIN.saturating_add(3_599_999_999_999),
                NonZero::<u16>::MIN,
            ),
            ..common::retry::ENDPOINT
        },
    )
    .expect("server plan");
    let cli_plan = client::Plan::<1>::new(
        common::retry::BIND,
        Config {
            outgoing_bytes_capacity: 4096,
            cid_rotation: cid::Rotation::from_nanos(
                NonZero::<u64>::MIN.saturating_add(3_599_999_999_999),
                NonZero::<u16>::MIN,
            ),
            ..common::retry::ENDPOINT
        },
    )
    .expect("client plan");
    let settings = Needs::from_tree(&(srv_plan.as_ref(), cli_plan.as_ref()))
        .expect("endpoint claims")
        .apply_to(Config::driver(settings::Datagram::new(
            settings::Buffers::try_from(32_u32).expect("receive buffers"),
            Len::fixed::<2048>(),
        )))
        .expect("driver configuration");
    let generation = recovery::executor(source, settings);
    let mut teardown = recovery::Teardown::new([Id::fixed::<0>(), Id::fixed::<1>()]);
    let mut native = domain::Teardown::default();
    let result = generation.run(
        &mut native,
        storage::Value::new((arena, large)),
        (),
        |(), loan, core| -> Result<usize, common::runtime::Error> {
            let (arena, large) = loan.pinned().get_ref();
            let mut packet = large
                .try_acquire(PAYLOAD.len())
                .expect("oversized resident owner");
            packet.payload_mut().copy_from_slice(PAYLOAD);
            let mut server_peer = Peer { handle: Ok(None) };
            let mut client_peer = Peer { handle: Ok(None) };
            let (server, client, bound) = {
                let driver = core.driver();
                let bound: Bound<Span> = Duration::from_secs(2).into();
                let server = srv_plan.bind(&mut server_peer, driver).expect("server");
                let client = cli_plan.bind(&mut client_peer, driver).expect("client");
                (server, client, bound)
            };
            let remote = server.local_addr();
            let mut report = session::Completion::new();
            let driven = core.with_quiesce(&mut report, App { server, client }, TIMEOUT, |app| {
                let authority = tls::client(key).expect("client TLS");
                let handle = loop {
                    let mut turn = app.turn(bound)?;
                    if let Some((mut endpoints, step)) = turn.step() {
                        let (Ok(_), Ok(_)) = (
                            &endpoints.server.handler().handle,
                            &endpoints.client.handler().handle,
                        ) else {
                            return Ok(());
                        };
                        let handle = endpoints
                            .client
                            .connect_with(
                                step.now(),
                                remote,
                                &authority,
                                client_options,
                                vec![0x42; dope_quic::runtime::routing::ENTROPY_LEN],
                            )
                            .expect("native client connection");
                        drop(authority);
                        let _ = turn.finish()?;
                        break handle;
                    }
                    turn.wait(bound, Duration::from_millis(10))?;
                };
                loop {
                    let mut turn = app.turn(bound)?;
                    if let Some((mut endpoints, step)) = turn.step() {
                        let (Ok(_), Ok(client_handle)) = (
                            &endpoints.server.handler().handle,
                            &endpoints.client.handler().handle,
                        ) else {
                            return Ok(());
                        };
                        if *client_handle == Some(handle) {
                            let pointer = packet.payload().as_ptr();
                            let Err(SendFailure::Admission(
                                packet,
                                Admission::Datagram(Error::Resident { required, maximum }),
                            )) = endpoints.client.try_pooled(step.now(), handle, packet)
                            else {
                                panic!("resident admission");
                            };
                            assert_eq!((required.get(), maximum), (8192, 4096));
                            assert_eq!(packet.payload().as_ptr(), pointer);
                            assert_eq!(packet.payload(), PAYLOAD);
                            drop(packet);
                            let _ = turn.finish()?;
                            break;
                        }
                    }
                    turn.wait(bound, Duration::from_millis(10))?;
                }
                let mut packet = loop {
                    let mut turn = app.turn(bound)?;
                    if let Some((mut endpoints, step)) = turn.step() {
                        let (Ok(_), Ok(_)) = (
                            &endpoints.server.handler().handle,
                            &endpoints.client.handler().handle,
                        ) else {
                            return Ok(());
                        };
                        let now = step.now();
                        let data = endpoints.client.with_conn(now, handle, |connection| {
                            let mut conn = connection.expect("one-byte receiver");
                            let mut data = None;
                            while let Some(event) = conn.poll_event() {
                                match event {
                                    Item::Writable => {}
                                    Item::Readable { id } => {
                                        assert_eq!(id.id().get(), 3);
                                        let (held, eof) = conn.hold_eof(id);
                                        assert!(!eof);
                                        if let Some(held) = held {
                                            assert!(
                                                data.replace(held.release(&mut conn)).is_none()
                                            );
                                        }
                                    }
                                    _ => panic!("one-byte stream event"),
                                }
                            }
                            data
                        });
                        if let Some(data) = data {
                            assert_eq!(data.as_slice(), b"x");
                            let mut packet =
                                arena.try_acquire(PAYLOAD.len()).expect("packet arena slot");
                            packet.payload_mut().copy_from_slice(PAYLOAD);
                            let pointer = packet.payload().as_ptr();
                            let Err(SendFailure::Full(packet)) =
                                endpoints.client.try_pooled(now, handle, packet)
                            else {
                                panic!("pending receive credit");
                            };
                            assert_eq!(packet.payload().as_ptr(), pointer);
                            assert_eq!(packet.payload(), PAYLOAD);
                            drop(data);
                            let _ = turn.finish()?;
                            break packet;
                        }
                    }
                    turn.wait(bound, Duration::from_millis(10))?;
                };
                loop {
                    let mut turn = app.turn(bound)?;
                    if let Some((mut endpoints, step)) = turn.step() {
                        let (Ok(_), Ok(_)) = (
                            &endpoints.server.handler().handle,
                            &endpoints.client.handler().handle,
                        ) else {
                            return Ok(());
                        };
                        let now = step.now();
                        let ready = endpoints.client.with_conn(now, handle, |connection| {
                            let mut conn = connection.expect("pooled retry connection");
                            match conn.poll_event() {
                                Some(Item::Writable) => true,
                                None => false,
                                _ => panic!("pooled retry event"),
                            }
                        });
                        if ready {
                            match endpoints.client.try_pooled(now, handle, packet) {
                                Ok(()) => {
                                    assert_eq!(arena.available(), 0);
                                    let _ = turn.finish()?;
                                    break;
                                }
                                Err(SendFailure::Full(returned)) => packet = returned,
                                _ => panic!("native pooled retry"),
                            }
                        }
                    }
                    turn.wait(bound, Duration::from_millis(10))?;
                }
                loop {
                    let mut turn = app.turn(bound)?;
                    if let Some((mut endpoints, step)) = turn.step() {
                        let (Ok(server_handle), Ok(_)) = (
                            &endpoints.server.handler().handle,
                            &endpoints.client.handler().handle,
                        ) else {
                            return Ok(());
                        };
                        let now = step.now();
                        let handle = (*server_handle).expect("stream sender");
                        let data = endpoints.server.with_conn(now, handle, |connection| {
                            connection.expect("datagram receiver").recv_datagram()
                        });
                        if let Some(data) = data {
                            assert_eq!(data, PAYLOAD);
                            let _ = turn.finish()?;
                            break;
                        }
                    }
                    turn.wait(bound, Duration::from_millis(10))?;
                }
                stop.fire().expect("shutdown");
                app.run_for(TIMEOUT).map(|_| ())
            });
            let _ = server_peer.handle?;
            let _ = client_peer.handle?;
            driven
                .expect("session completion")
                .expect("application completion");
            assert_eq!(large.available(), 1);
            Ok(arena.available())
        },
        &mut teardown,
    );
    let output = result
        .as_ref()
        .map_err(|error| error.cause())
        .expect("driver retirement");
    teardown
        .verify()
        .expect("both endpoint receives retire exactly once");
    let free = *output.as_ref().expect("pooled observer callbacks");
    assert_eq!(free, 1);
}
