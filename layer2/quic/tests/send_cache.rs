pub mod common;

use o3::buffer::resident;
use common::{peer::Config, runtime::gso};
use dope_quic::{
    conn::stream::{Error, SendOutcome},
    errors::Code,
    stream::send,
};
use o3::buffer::{self, segments, storage};
use std::{convert::Infallible, time::Duration};

#[test]
fn native_cache_retains_only_copied_owners() {
    for (wire, resident, parts) in [(None, 64, None), (Some(64), 64, None), (None, 128, Some(2))] {
        let server_options = Config::default().try_build().expect("server transport");
        let options = Config::default()
            .try_build()
            .expect("client transport")
            .into_builder();
        let client_options = if let Some(bytes) = wire {
            options.send_bytes(bytes).resident(resident).try_build()
        } else if let Some(parts) = parts {
            options.resident(resident).send_parts(parts).try_build()
        } else {
            options.resident(resident).try_build()
        }
        .expect("original send ceilings");
        gso::run(
            server_options,
            client_options,
            Duration::from_secs(5),
            |app, _, client, bound| {
                if resident == 128 {
                    loop {
                        let mut turn = app.turn(bound).expect("external reset turn");
                        if let Some((mut endpoints, step)) = turn.step() {
                            endpoints
                                .client
                                .with_conn(step.now(), client, |connection| {
                                    let mut conn = connection.expect("client access");
                                    let stream = conn.open_bidi().expect("external owner stream");
                                    let retained = storage::Shared::try_from(&mut vec![0x82; 64])
                                        .expect("shared backing");
                                    let retained = segments::raw::Data::<'_, (), Infallible>::new(
                                        storage::Shared::<resident::State<'_>>::from(retained),
                                    )
                                    .expect("positive retained input");
                                    let parts = (
                                        send::Buffer::Owned(vec![0x81; 64]),
                                        Some(send::Buffer::Retained(retained)),
                                        send::Boundary::More,
                                    );
                                    assert!(matches!(
                                        conn.try_send(stream.send(), parts),
                                        SendOutcome::Accepted
                                    ));
                                    assert_eq!(conn.view().stream_active(), 128);
                                    assert_eq!(conn.view().stream_cached(), 0);
                                    assert_eq!(conn.view().stream_segments(), 2);
                                    conn.reset(stream.send(), Code::from_u8(0x83))
                                        .expect("reset external owners");
                                    assert_eq!(conn.view().stream_wire_bytes(), 0);
                                    assert_eq!(conn.view().stream_resident(), 0);
                                    assert_eq!(conn.view().stream_active(), 0);
                                    assert_eq!(conn.view().stream_cached(), 0);
                                    assert_eq!(conn.view().stream_segments(), 0);
                                });
                            let _ = turn.finish().expect("finish external reset");
                            break;
                        }
                        turn.wait(bound, Duration::from_millis(10))
                            .expect("external reset wait");
                    }
                } else {
                    let id = loop {
                        let mut turn = app.turn(bound).expect("cache warm turn");
                        if let Some((mut endpoints, step)) = turn.step() {
                            let id = endpoints
                                .client
                                .with_conn(step.now(), client, |connection| {
                                    let mut conn = connection.expect("client access");
                                    let stream = conn.open_bidi().expect("cache stream");
                                    let bytes = if wire.is_some() {
                                        &[0x71; 64]
                                    } else {
                                        &[0x61; 64]
                                    };
                                    conn.send(stream.send(), bytes)
                                        .expect("64-byte borrowed input");
                                    assert_eq!(conn.view().stream_active(), 64);
                                    assert_eq!(conn.view().stream_cached(), 0);
                                    assert_eq!(conn.view().stream_resident(), 64);
                                    stream.id()
                                });
                            let _ = turn.finish().expect("finish cache warm input");
                            break id;
                        }
                        turn.wait(bound, Duration::from_millis(10))
                            .expect("cache warm wait");
                    };
                    loop {
                        let mut turn = app.turn(bound).expect("cache ACK turn");
                        if let Some((endpoints, _)) = turn.step() {
                            let (_, _, view) = endpoints.client.inspect(client).expect("client");
                            if view.stream_wire_bytes() == 0 {
                                assert_eq!(view.stream_active(), 0);
                                assert_eq!(view.stream_cached(), 64);
                                assert_eq!(view.stream_resident(), 64);
                                let _ = turn.finish().expect("finish cache ACK");
                                break;
                            }
                        }
                        turn.wait(bound, Duration::from_millis(10))
                            .expect("cache ACK wait");
                    }
                    if wire.is_some() {
                        loop {
                            let mut turn = app.turn(bound).expect("cached block turn");
                            if let Some((mut endpoints, step)) = turn.step() {
                                endpoints
                                    .client
                                    .with_conn(step.now(), client, |connection| {
                                        let mut conn = connection.expect("client access");
                                        let send =
                                            conn.resolve_send(id).expect("same send direction");
                                        for bytes in [&[0x72; 16][..]; 4] {
                                            assert!(matches!(
                                                conn.try_send(
                                                    send,
                                                    send::Buffer::inline(bytes)
                                                        .expect("inline input")
                                                ),
                                                SendOutcome::Accepted
                                            ));
                                        }
                                        assert_eq!(conn.view().stream_wire_bytes(), 64);
                                        assert_eq!(conn.view().stream_resident(), 64);
                                        assert_eq!(
                                            conn.send(send, &[0x73; 64]),
                                            Err(Error::Capacity)
                                        );
                                        assert_eq!(conn.view().stream_wire_bytes(), 64);
                                        assert_eq!(conn.view().stream_cached(), 64);
                                        assert_eq!(conn.view().stream_resident(), 64);
                                    });
                                let _ = turn.finish().expect("finish cached block");
                                break;
                            }
                            turn.wait(bound, Duration::from_millis(10))
                                .expect("cached block wait");
                        }
                    } else {
                        loop {
                            let mut turn = app.turn(bound).expect("smaller copied input turn");
                            if let Some((mut endpoints, step)) = turn.step() {
                                endpoints
                                    .client
                                    .with_conn(step.now(), client, |connection| {
                                        let mut conn = connection.expect("client access");
                                        let send =
                                            conn.resolve_send(id).expect("same send direction");
                                        conn.send(send, &[0x63; 32])
                                            .expect("warmed owner covers 32 bytes");
                                        assert_eq!(conn.view().stream_wire_bytes(), 32);
                                        assert_eq!(conn.view().stream_active(), 64);
                                        assert_eq!(conn.view().stream_cached(), 0);
                                    });
                                let _ = turn.finish().expect("finish smaller input");
                                break;
                            }
                            turn.wait(bound, Duration::from_millis(10))
                                .expect("smaller input wait");
                        }
                        loop {
                            let mut turn = app.turn(bound).expect("smaller ACK turn");
                            if let Some((endpoints, _)) = turn.step() {
                                let (_, _, view) =
                                    endpoints.client.inspect(client).expect("client");
                                if view.stream_wire_bytes() == 0 {
                                    assert_eq!(view.stream_cached(), 64);
                                    let _ = turn.finish().expect("finish smaller ACK");
                                    break;
                                }
                            }
                            turn.wait(bound, Duration::from_millis(10))
                                .expect("smaller ACK wait");
                        }
                        loop {
                            let mut turn = app.turn(bound).expect("external eviction turn");
                            if let Some((mut endpoints, step)) = turn.step() {
                                endpoints
                                    .client
                                    .with_conn(step.now(), client, |connection| {
                                        let mut conn = connection.expect("client access");
                                        let send =
                                            conn.resolve_send(id).expect("same send direction");
                                        assert!(matches!(
                                            conn.try_send(
                                                send,
                                                send::Buffer::Owned(vec![0x62; 64])
                                            ),
                                            SendOutcome::Accepted
                                        ));
                                        assert_eq!(conn.view().stream_active(), 64);
                                        assert_eq!(conn.view().stream_cached(), 0);
                                        assert_eq!(conn.view().stream_resident(), 64);
                                    });
                                let _ = turn.finish().expect("finish external eviction");
                                break;
                            }
                            turn.wait(bound, Duration::from_millis(10))
                                .expect("external eviction wait");
                        }
                        loop {
                            let mut turn = app.turn(bound).expect("external ACK turn");
                            if let Some((endpoints, _)) = turn.step() {
                                let (_, _, view) =
                                    endpoints.client.inspect(client).expect("client");
                                if view.stream_wire_bytes() == 0 {
                                    assert_eq!(view.stream_resident(), 0);
                                    assert_eq!(view.stream_cached(), 0);
                                    let _ = turn.finish().expect("finish external ACK");
                                    break;
                                }
                            }
                            turn.wait(bound, Duration::from_millis(10))
                                .expect("external ACK wait");
                        }
                    }
                }
            },
        )
        .expect("native application");
    }
}
