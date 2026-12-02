pub mod common;

use common::peer::{self, Config};
use dope_quic::{conn::Epoch, wire::packet::cid};
use dope_test::alloc::Tracker;
use std::time::{Duration, Instant};

#[global_allocator]
static ALLOCATOR: Tracker = Tracker::new();

#[test]
fn due_ack_survives_no_fit_and_bypasses_congestion() -> Result<(), peer::Setup> {
    let config = Config::default();
    let (mut server, mut client, mut work) = peer::try_connections(
        config.try_build()?,
        config.try_build()?,
        cid::Id::try_from([0x71; 8]).map_err(peer::Setup::Id)?,
    )?;
    let start = Instant::now() + Duration::from_secs(1);
    let mut now = start;
    for turn in 0..32 {
        let delay = Duration::from_millis(turn * 10);
        now = start
            .checked_add(delay)
            .ok_or(peer::Setup::Deadline(start, delay))?;
        let (packets, result) = client.send(now);
        result.expect("client settling output");
        for mut packet in packets {
            server
                .recv(&mut work, packet.as_mut(), now)
                .expect("server settling input");
        }
        let (packets, result) = server.send(now);
        result.expect("server settling output");
        for mut packet in packets {
            client
                .recv(&mut work, packet.as_mut(), now)
                .expect("client settling input");
        }
    }
    assert_eq!(client.view().unacked(Epoch::Application), 0);
    assert_eq!(server.view().unacked(Epoch::Application), 0);
    now += Duration::from_secs(1);

    for byte in 0..128_u8 {
        client
            .try_datagram(vec![byte; 1_100])
            .expect("pending datagram");
    }
    let mut bytes = Vec::new();
    let mut ranges = Vec::new();
    for _ in 0..64 {
        let (packets, result) = client.send_into(&mut bytes, &mut ranges, now, 64, 1_200);
        result.expect("congestion output");
        assert!(
            client.view().in_flight() <= client.view().window(),
            "ordinary output must fit the congestion window",
        );
        if packets.len() == 0 {
            break;
        }
        now = client.view().send_at(now + Duration::from_nanos(1));
    }
    let full = client.view().in_flight();
    assert!(
        full > 0 && client.view().window() - full < client.view().mtu(),
        "closed congestion window: in_flight={full}, cwnd={}",
        client.view().window(),
    );

    server.try_datagram(vec![0x7a]).expect("ACK stimulus");
    let (packets, result) = server.send_into(&mut bytes, &mut ranges, now, 1, 1_200);
    result.expect("ACK stimulus output");
    assert_eq!(packets.len(), 1);
    assert_eq!(server.view().unacked(Epoch::Application), 1);
    for packet in packets {
        client
            .recv(&mut work, packet, now)
            .expect("ACK stimulus input");
    }

    let ack_at = now + Duration::from_millis(25);
    {
        let (packets, result) = client.send_into(&mut bytes, &mut ranges, ack_at, 1, 1);
        result.expect("no-fit output");
        assert_eq!(packets.len(), 0);
    }
    assert_eq!(client.view().in_flight(), full);
    assert_eq!(server.view().unacked(Epoch::Application), 1);

    let measure = Tracker::begin();
    let (packets, result) = client.send_into(&mut bytes, &mut ranges, ack_at, 1, 1_200);
    result.expect("retained ACK output");
    let activity = measure.finish();
    assert_eq!(packets.len(), 1, "due ACK bypasses congestion and pacing");
    assert_eq!(activity.allocations, 0, "warmed ACK output");
    assert_eq!(
        client.view().in_flight(),
        full,
        "ACK carries no pending eliciting work"
    );
    for packet in packets {
        server.recv(&mut work, packet, ack_at).expect("ACK input");
    }
    assert_eq!(server.view().unacked(Epoch::Application), 0);
    Ok(())
}
