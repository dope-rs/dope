pub mod common;

use common::peer::{self, Config, Connections};
use dope_quic::{
    conn::stream::{SendOutcome, event::Item},
    errors::Code,
    stream::send,
    wire::packet::cid,
};
use o3::buffer::resident;
use o3::buffer::{segments, storage};
use std::{
    convert::Infallible,
    time::{Duration, Instant},
};

#[test]
fn pending_share_packets() -> Result<(), peer::Setup> {
    let config = Config::default();
    let Connections(mut server, mut client, mut work) = Connections::try_new(
        config.try_build()?,
        config.try_build()?,
        cid::Id::try_from([0x71; 8]).map_err(peer::Setup::Id)?,
    )?;
    client.access(|mut client| {
        server.access(|mut server| {
            let active = client.open_uni().expect("first stream");
            let waiting = client.open_uni().expect("second stream");
            client
                .send(active, &[0x51; 4_096])
                .expect("first stream bytes");
            client.send(waiting, &[0x52]).expect("second stream byte");
            let peer = server
                .resolve_recv(waiting.id())
                .expect("receive direction");
            let mut bytes = Vec::new();
            let mut ranges = Vec::new();
            let mut now = Instant::now() + Duration::from_secs(1);
            for _ in 0..2 {
                let sent_at = client.view().send_at(now);
                let (packets, result) =
                    client.send_into(&mut bytes, &mut ranges, sent_at, 1, 1_200);
                result.expect("one packet output");
                for packet in packets {
                    server
                        .recv_packet(&mut work, packet, sent_at)
                        .expect("stream input");
                }
                now = sent_at + Duration::from_millis(1);
                let (packets, result) = client.send_into(&mut bytes, &mut ranges, now, 0, 1_200);
                result.expect("zero packet output");
                assert_eq!(packets.len(), 0);
            }
            assert_eq!(server.recv_buffer(peer).as_deref(), Some(&[0x52][..]));
        });
    });
    Ok(())
}

#[test]
fn retained_prefix_ack() -> Result<(), peer::Setup> {
    let mut config = Config::new(1 << 20, 1 << 20, 0, 1);
    config.local = Some([0, 1]);
    let Connections(mut server, mut client, mut work) = Connections::try_new(
        config.try_build()?,
        config.try_build()?,
        cid::Id::try_from([0x71; 8]).map_err(peer::Setup::Id)?,
    )?;
    client.access(|mut client| {
        server.access(|mut server| {
            let stream = client.open_uni().expect("retained stream");
            let mut first = vec![0x71; 700];
            let first = storage::Shared::try_from(&mut first).expect("first retained owner");
            let first = segments::raw::Data::<'_, (), Infallible>::new(storage::Shared::<
                resident::State<'_>,
            >::from(first))
            .expect("nonempty first owner");
            let mut second = vec![0x72; 700];
            let second = storage::Shared::try_from(&mut second).expect("second retained owner");
            let second = segments::raw::Data::<'_, (), Infallible>::new(storage::Shared::<
                resident::State<'_>,
            >::from(second))
            .expect("nonempty second owner");
            let parts = (
                send::Buffer::Retained(first),
                Some(send::Buffer::Retained(second)),
                send::Boundary::End,
            );
            assert!(matches!(
                client.try_send(stream, parts),
                SendOutcome::Accepted
            ));

            let sent_at = Instant::now() + Duration::from_secs(1);
            let mut bytes = Vec::new();
            let mut ranges = Vec::new();
            let (mut packets, result) =
                client.send_into(&mut bytes, &mut ranges, sent_at, 2, 1_200);
            result.expect("retained stream output");
            assert_eq!(packets.len(), 2);
            let prefix = packets.next().expect("prefix packet");
            for packet in packets {
                server
                    .recv_packet(&mut work, packet, sent_at)
                    .expect("suffix input");
            }

            let ack_at = server.view().send_at(sent_at + Duration::from_millis(1));
            let (packets, result) = server.send_output(ack_at);
            result.expect("suffix acknowledgement output");
            for mut packet in packets {
                client
                    .recv_packet(&mut work, packet.as_mut(), ack_at)
                    .expect("suffix acknowledgement input");
            }
            server
                .recv_packet(&mut work, prefix, ack_at)
                .expect("held prefix input");
            let mut expected = vec![0x71; 700];
            expected.resize(1_400, 0x72);
            let receive = server.resolve_recv(stream.id()).expect("receive direction");
            let mut received = Vec::with_capacity(1_400);
            assert_eq!(server.recv(receive, &mut received), Ok(1_400));
            assert_eq!(received, expected);

            let ack_at = server.view().send_at(ack_at);
            let (packets, result) = server.send_output(ack_at);
            result.expect("prefix acknowledgement output");
            assert!(!packets.is_empty());
            for mut packet in packets {
                client
                    .recv_packet(&mut work, packet.as_mut(), ack_at)
                    .expect("prefix acknowledgement input");
            }
            assert!(client.view().is_ready() && server.view().is_ready());
        });
    });
    Ok(())
}

#[test]
fn late_control_keeps_slot() -> Result<(), peer::Setup> {
    let mut config = Config::new(64, 1 << 20, 0, 2);
    config.local = Some([0, 2]);
    let local = config.try_build()?;
    let delay = Duration::from_millis(u64::from(local.params().timing().ack_ms()));
    let Connections(mut server, mut client, mut work) = Connections::try_new(
        local,
        config.try_build()?,
        cid::Id::try_from([0x71; 8]).map_err(peer::Setup::Id)?,
    )?;
    client.access(|mut client| {
        server.access(|mut server| {
            let victim = client.open_uni().expect("victim stream");
            let anchor = client.open_uni().expect("anchor stream");
            let old_recv = server.resolve_recv(victim.id()).expect("victim receive");
            let held_rx = server.resolve_recv(anchor.id()).expect("anchor receive");
            client.send(victim, &[0x51; 64]).expect("victim bytes");
            client.send(anchor, &[0x52; 64]).expect("anchor bytes");

            let sent_at = Instant::now() + Duration::from_secs(1);
            let mut bytes = Vec::new();
            let mut ranges = Vec::new();
            let (packets, result) = client.send_into(&mut bytes, &mut ranges, sent_at, 4, 1_200);
            result.expect("initial stream output");
            assert_ne!(packets.len(), 0);
            for packet in packets {
                server
                    .recv_packet(&mut work, packet, sent_at)
                    .expect("initial stream input");
            }

            let mut received = Vec::with_capacity(128);
            assert_eq!(server.recv(old_recv, &mut received), Ok(64));
            assert_eq!(received, [0x51; 64]);

            let ctrl_at = server.view().send_at(sent_at + Duration::from_millis(1));
            let (packets, result) = server.send_into(&mut bytes, &mut ranges, ctrl_at, 1, 1_200);
            result.expect("old receive credit output");
            assert_ne!(packets.len(), 0);
            for packet in packets {
                client
                    .recv_packet(&mut work, packet, ctrl_at)
                    .expect("old receive credit input");
            }

            let old_at = client.view().send_at(ctrl_at + delay);
            let mut held = Vec::new();
            let mut spans = Vec::new();
            let (late_ack, result) = client.send_into(&mut held, &mut spans, old_at, 1, 1_200);
            result.expect("old credit acknowledgement");
            assert_ne!(late_ack.len(), 0);

            client
                .reset(victim, Code::from_u8(0x61))
                .expect("reset victim");
            let reset_at = old_at + Duration::from_millis(1);
            let (reset, result) = client.send_into(&mut bytes, &mut ranges, reset_at, 1, 1_200);
            result.expect("reset output");
            assert_ne!(reset.len(), 0);

            server
                .stop(old_recv, Code::from_u8(0x62))
                .expect("stop victim");
            let loss_at =
                server.view().next_timer().expect("control PTO") + Duration::from_millis(1);
            assert_eq!(server.try_loss(loss_at), Ok(()));
            for packet in reset {
                server
                    .recv_packet(&mut work, packet, loss_at)
                    .expect("reset input");
            }

            let free_at = server.view().send_at(loss_at + Duration::from_millis(1));
            let (packets, result) = server.send_into(&mut bytes, &mut ranges, free_at, 2, 1_200);
            result.expect("reset acknowledgement and probe");
            assert_ne!(packets.len(), 0);
            for packet in packets {
                client
                    .recv_packet(&mut work, packet, free_at)
                    .expect("reset acknowledgement input");
            }
            assert!(matches!(server.poll_event(), Some(Item::Readable { id }) if id == held_rx));
            assert!(matches!(
                server.poll_event(),
                Some(Item::Reset { id, error_code })
                    if id == old_recv && error_code == Code::from_u8(0x61)
            ));

            let limit_at = server.view().send_at(free_at + Duration::from_millis(1));
            let (packets, result) = server.send_into(&mut bytes, &mut ranges, limit_at, 2, 1_200);
            result.expect("replenished stream limit output");
            for packet in packets {
                client
                    .recv_packet(&mut work, packet, limit_at)
                    .expect("replenished stream limit input");
            }

            let next = client.open_uni().expect("replacement stream");
            let new_recv = server.resolve_recv(next.id()).expect("replacement receive");
            client.send(next, &[0x53; 64]).expect("replacement bytes");
            let new_at = client.view().send_at(limit_at + Duration::from_millis(1));
            let (packets, result) = client.send_into(&mut bytes, &mut ranges, new_at, 1, 1_200);
            result.expect("replacement stream output");
            assert_ne!(packets.len(), 0);
            for packet in packets {
                server
                    .recv_packet(&mut work, packet, new_at)
                    .expect("replacement stream input");
            }
            received.clear();
            assert_eq!(server.recv(new_recv, &mut received), Ok(64));
            assert_eq!(received, [0x53; 64]);

            let late_at = new_at + Duration::from_millis(1);
            for packet in late_ack {
                server
                    .recv_packet(&mut work, packet, late_at)
                    .expect("late old credit acknowledgement");
            }

            let grant_at = server.view().send_at(late_at + Duration::from_millis(1));
            let (packets, result) = server.send_into(&mut bytes, &mut ranges, grant_at, 1, 1_200);
            result.expect("replacement credit output");
            assert_ne!(packets.len(), 0);
            for packet in packets {
                client
                    .recv_packet(&mut work, packet, grant_at)
                    .expect("replacement credit input");
            }

            client
                .send(next, &[0x53; 64])
                .expect("second replacement segment");
            client.finish(next).expect("replacement FIN");
            client.finish(anchor).expect("anchor FIN");
            for turn in 1..=16 {
                let now = grant_at + Duration::from_millis(turn * 10);
                let (packets, result) = client.send_output(now);
                result.expect("client output");
                for mut packet in packets {
                    server
                        .recv_packet(&mut work, packet.as_mut(), now)
                        .expect("server input");
                }
                let (packets, result) = server.send_output(now);
                result.expect("server output");
                for mut packet in packets {
                    client
                        .recv_packet(&mut work, packet.as_mut(), now)
                        .expect("client input");
                }
            }

            assert_eq!(server.recv(new_recv, &mut received), Ok(64));
            assert_eq!(received, [0x53; 128]);
            let mut held = Vec::new();
            assert_eq!(server.recv(held_rx, &mut held), Ok(64));
            assert_eq!(held, [0x52; 64]);
            assert!(server.is_recv_eof(new_recv));
            assert!(server.is_recv_eof(held_rx));
            assert!(client.view().is_ready() && server.view().is_ready());
        });
    });
    Ok(())
}

#[test]
fn reclaim_admitted_head() -> Result<(), peer::Setup> {
    for groups in [1, 32] {
        let mut config = Config::new(1 << 20, 1 << 20, 0, 64);
        config.local = Some([0, 64]);
        let options = config.try_build()?;
        let delay = Duration::from_millis(u64::from(options.params().timing().ack_ms()) + 1);
        let client = config
            .try_build()?
            .into_builder()
            .stream::<32>()
            .try_build()
            .map_err(peer::Setup::Options)?;
        let Connections(mut server, mut client, mut work) = Connections::try_new(
            options,
            client,
            cid::Id::try_from([0x74; 8]).map_err(peer::Setup::Id)?,
        )?;
        client.access(|mut client| {
            server.access(|mut server| {
                let mut owners = Vec::with_capacity(groups);
                for _ in 0..groups {
                    owners.push(client.open_uni().map_err(peer::Setup::Stream)?);
                }
                let mut bytes = Vec::new();
                let mut ranges = Vec::new();
                let mut prefixes = Vec::new();
                let mut received = Vec::new();
                let mut now = Instant::now() + Duration::from_secs(1);
                for ordinal in 0..32 {
                    if groups == 1 && ordinal != 0 {
                        now = client.view().send_at(now + Duration::from_millis(1));
                        let (packets, result) =
                            client.send_into(&mut bytes, &mut ranges, now, 1, 1_200);
                        result.map_err(peer::Setup::ClientOutput)?;
                        for packet in packets {
                            prefixes.push(packet.to_vec());
                        }
                    }
                    let owner = owners[ordinal % groups];
                    client.send(owner, b"x").map_err(peer::Setup::Stream)?;
                    now = client.view().send_at(now + Duration::from_millis(1));
                    let (packets, result) =
                        client.send_into(&mut bytes, &mut ranges, now, 1, 1_200);
                    result.map_err(peer::Setup::ClientOutput)?;
                    assert_eq!(packets.len(), 1, "groups={groups}, ordinal={ordinal}");
                    if groups == 1 && ordinal == 0 {
                        for packet in packets {
                            prefixes.push(packet.to_vec());
                        }
                        continue;
                    }
                    if groups == 32 && ordinal != 31 {
                        drop(packets);
                        for step in 0..3 {
                            client
                                .try_datagram(vec![0])
                                .map_err(peer::Setup::ClientDatagram)?;
                            now = client.view().send_at(now + Duration::from_millis(1));
                            let (packets, result) =
                                client.send_into(&mut bytes, &mut ranges, now, 1, 1_200);
                            result.map_err(peer::Setup::ClientOutput)?;
                            assert_eq!(
                                packets.len(),
                                1,
                                "groups={groups}, ordinal={ordinal}, step={step}"
                            );
                            for packet in packets {
                                server
                                    .recv_packet(&mut work, packet, now)
                                    .map_err(peer::Setup::ServerInput)?;
                                drop(server.recv_datagram());
                            }
                        }
                    } else {
                        for packet in packets {
                            server
                                .recv_packet(&mut work, packet, now)
                                .map_err(peer::Setup::ServerInput)?;
                        }
                    }
                    if ordinal == 31 {
                        break;
                    }
                    now = server.view().send_at(now + delay);
                    let (packets, result) =
                        server.send_into(&mut bytes, &mut ranges, now, 1, 1_200);
                    result.map_err(peer::Setup::ServerOutput)?;
                    assert_ne!(packets.len(), 0, "groups={groups}, ordinal={ordinal}");
                    for packet in packets {
                        client
                            .recv_packet(&mut work, packet, now)
                            .map_err(peer::Setup::ClientInput)?;
                    }
                    if groups == 32 {
                        client
                            .reset(owner, Code::from_u8(7))
                            .map_err(peer::Setup::Stream)?;
                        now = client.view().send_at(now + Duration::from_millis(1));
                        let (packets, result) =
                            client.send_into(&mut bytes, &mut ranges, now, 1, 1_200);
                        result.map_err(peer::Setup::ClientOutput)?;
                        assert_eq!(
                            packets.len(),
                            1,
                            "groups={groups}, ordinal={ordinal}, reset"
                        );
                        for packet in packets {
                            server
                                .recv_packet(&mut work, packet, now)
                                .map_err(peer::Setup::ServerInput)?;
                        }
                        now = server.view().send_at(now + delay);
                        let (packets, result) =
                            server.send_into(&mut bytes, &mut ranges, now, 1, 1_200);
                        result.map_err(peer::Setup::ServerOutput)?;
                        assert_ne!(
                            packets.len(),
                            0,
                            "groups={groups}, ordinal={ordinal}, reset"
                        );
                        for packet in packets {
                            client
                                .recv_packet(&mut work, packet, now)
                                .map_err(peer::Setup::ClientInput)?;
                        }
                    }
                }
                if groups == 1 {
                    for mut packet in prefixes {
                        server
                            .recv_packet(&mut work, &mut packet, now)
                            .map_err(peer::Setup::ServerInput)?;
                    }
                }
                let old = owners[groups - 1];
                let recv = server.resolve_recv(old.id()).map_err(peer::Setup::Stream)?;
                assert_eq!(
                    server.recv(recv, &mut received),
                    Ok(if groups == 1 { 32 } else { 1 }),
                    "groups={groups}"
                );
                now = server.view().send_at(now + delay);
                let mut held = Vec::new();
                let mut spans = Vec::new();
                let (late, result) = server.send_into(&mut held, &mut spans, now, 1, 1_200);
                result.map_err(peer::Setup::ServerOutput)?;
                assert_ne!(late.len(), 0, "groups={groups}");
                client
                    .reset(old, Code::from_u8(7))
                    .map_err(peer::Setup::Stream)?;
                let fresh = client.open_uni().map_err(peer::Setup::Stream)?;
                client.send(fresh, b"new").map_err(peer::Setup::Stream)?;
                now = client.view().send_at(now + Duration::from_millis(1));
                let (packets, result) = client.send_into(&mut bytes, &mut ranges, now, 1, 1_200);
                result.map_err(peer::Setup::ClientOutput)?;
                for packet in packets {
                    server
                        .recv_packet(&mut work, packet, now)
                        .map_err(peer::Setup::ServerInput)?;
                }
                let recv = server
                    .resolve_recv(fresh.id())
                    .map_err(peer::Setup::Stream)?;
                received.clear();
                assert_eq!(server.recv(recv, &mut received), Ok(3), "groups={groups}");
                assert_eq!(received, b"new");
                for packet in late {
                    client
                        .recv_packet(&mut work, packet, now)
                        .map_err(peer::Setup::ClientInput)?;
                }
                assert_eq!(client.view().charge().wire_bytes, 3, "groups={groups}");
                now = server.view().send_at(now + delay);
                let (packets, result) = server.send_output(now);
                result.map_err(peer::Setup::ServerOutput)?;
                for mut packet in packets {
                    client
                        .recv_packet(&mut work, packet.as_mut(), now)
                        .map_err(peer::Setup::ClientInput)?;
                }
                assert_eq!(client.view().charge().wire_bytes, 0, "groups={groups}");
                Ok::<(), peer::Setup>(())
            })
        })?;
    }
    Ok(())
}
