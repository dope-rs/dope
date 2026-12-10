use crate::common::peer::{self, Config, Connections};
use dope_quic::conn::Packets;
use dope_quic::{conn::Epoch, wire::packet::cid};
use dope_test::alloc::Tracker;
use std::time::{Duration, Instant};

#[test]
fn sparse_ack_budget() {
    use crate::common::peer::sealer::Raw;
    use crate::common::suite::peers::packet::frames::{Frames, Item};
    use dope_quic::conn::{Workspace, life::accept};
    use dope_quic::{
        security::qkdf,
        wire::{frame, packet::long},
    };

    let id = cid::Id::try_from([0x75; 8]).expect("CID");
    let options = Config::default().try_build().expect("options");
    let (identity, _) = peer::raw(0x64).expect("identity");
    let mut server = accept::Authority::<0>::new(identity.server().expect("TLS"), options)
        .expect("authority")
        .accept::<Vec<u8>>(accept::Ids::initial(id, id, id))
        .expect("server");
    let mut work = Workspace::try_new().expect("workspace");
    let mut write =
        Raw::initial(id.as_slice(), rustls::Side::Client, 510).expect("client Initial key");
    let read = qkdf::Initial::try_new(id.as_slice())
        .expect("Initial keys")
        .try_server()
        .expect("server Initial key");
    let now = Instant::now();
    let (mut bytes, mut ranges) = (Vec::new(), Vec::new());
    let mut baseline = 0;
    for pn in (510..=642).chain([1150, 1300, 1810]) {
        let initial = peer::Initial::new(id.as_slice(), id.as_slice(), pn);
        let ping = &[frame::TYPE_PING];
        let mut packet = if pn <= 642 {
            initial.seal_with(ping, &mut write)
        } else {
            initial.seal(ping)
        }
        .expect("Initial");
        if pn % 2 != 0 {
            continue;
        }
        let mut output = Packets::new(&mut server);
        output.recv(&mut work, &mut packet, now).expect("PING");
        let (limit, expected) = match pn {
            510 => (1200, 0),
            638 => (baseline + 128, 63),
            640 => (baseline + 129, 64),
            642 => (1200, 66),
            1150 => (1200, 3),
            1300 | 1810 => (1200, 1),
            _ => continue,
        };
        let (mut packets, result) = output.send_into(&mut bytes, &mut ranges, now, 1, limit);
        result.expect("ACK output");
        let wire = packets.next().expect("ACK packet");
        if pn == 510 {
            baseline = wire.len();
        }
        let long::Parsed::Initial(ack) = long::Parsed::parse(wire).expect("header") else {
            panic!("initial");
        };
        let ack = ack.decrypt(&read, 0).expect("ACK protection");
        assert_eq!(
            Frames::new(ack.body()).read().expect("ACK ranges"),
            Some(Item::Ack {
                largest: pn,
                count: expected,
                first: 0,
                ecn: false
            })
        );
    }
}

#[test]
fn ack_survives_pressure() -> Result<(), peer::Setup> {
    let config = Config::default();
    let Connections(mut server, mut client, mut work) = Connections::try_new(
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
        let (packets, result) = Packets::new(&mut client).send(now);
        result.expect("client settling output");
        for mut packet in packets {
            Packets::new(&mut server)
                .recv(&mut work, packet.as_mut(), now)
                .expect("server settling input");
        }
        let (packets, result) = Packets::new(&mut server).send(now);
        result.expect("server settling output");
        for mut packet in packets {
            Packets::new(&mut client)
                .recv(&mut work, packet.as_mut(), now)
                .expect("client settling input");
        }
    }
    assert_eq!(
        client
            .view()
            .output()
            .recovery
            .packet_journals
            .count(Epoch::Application),
        0
    );
    assert_eq!(
        server
            .view()
            .output()
            .recovery
            .packet_journals
            .count(Epoch::Application),
        0
    );
    now += Duration::from_secs(1);

    for byte in 0..128_u8 {
        Packets::new(&mut client)
            .try_datagram(vec![byte; 1_100])
            .expect("pending datagram");
    }
    let mut bytes = Vec::new();
    let mut ranges = Vec::new();
    for _ in 0..64 {
        let (packets, result) =
            Packets::new(&mut client).send_into(&mut bytes, &mut ranges, now, 64, 1_200);
        result.expect("congestion output");
        assert!(
            client.view().output().recovery.packet_journals.flight()
                <= client.view().output().cc.metrics().window(),
            "ordinary output must fit the congestion window",
        );
        if packets.len() == 0 {
            break;
        }
        now = client.view().send_at(now + Duration::from_nanos(1));
    }
    let full = client.view().output().recovery.packet_journals.flight();
    assert!(
        full > 0
            && client.view().output().cc.metrics().window() - full
                < client.view().output().cc.metrics().current_mtu(),
        "closed congestion window: in_flight={full}, cwnd={}",
        client.view().output().cc.metrics().window(),
    );

    Packets::new(&mut server)
        .try_datagram(vec![0x7a])
        .expect("ACK stimulus");
    let (packets, result) =
        Packets::new(&mut server).send_into(&mut bytes, &mut ranges, now, 1, 1_200);
    result.expect("ACK stimulus output");
    assert_eq!(packets.len(), 1);
    assert_eq!(
        server
            .view()
            .output()
            .recovery
            .packet_journals
            .count(Epoch::Application),
        1
    );
    for packet in packets {
        Packets::new(&mut client)
            .recv(&mut work, packet, now)
            .expect("ACK stimulus input");
    }

    let ack_at = now + Duration::from_millis(25);
    {
        let (packets, result) =
            Packets::new(&mut client).send_into(&mut bytes, &mut ranges, ack_at, 1, 1);
        result.expect("no-fit output");
        assert_eq!(packets.len(), 0);
    }
    assert_eq!(
        client.view().output().recovery.packet_journals.flight(),
        full
    );
    assert_eq!(
        server
            .view()
            .output()
            .recovery
            .packet_journals
            .count(Epoch::Application),
        1
    );

    let measure = Tracker::begin();
    let (packets, result) =
        Packets::new(&mut client).send_into(&mut bytes, &mut ranges, ack_at, 1, 1_200);
    result.expect("retained ACK output");
    let activity = measure.finish();
    assert_eq!(packets.len(), 1, "due ACK bypasses congestion and pacing");
    assert_eq!(activity.allocations, 0, "warmed ACK output");
    assert_eq!(
        client.view().output().recovery.packet_journals.flight(),
        full,
        "ACK carries no pending eliciting work"
    );
    for packet in packets {
        Packets::new(&mut server)
            .recv(&mut work, packet, ack_at)
            .expect("ACK input");
    }
    assert_eq!(
        server
            .view()
            .output()
            .recovery
            .packet_journals
            .count(Epoch::Application),
        0
    );
    Ok(())
}
