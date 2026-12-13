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
        Connections::exchange(&mut server, &mut client, &mut work, now)?;
    }
    for endpoint in [&client, &server] {
        let journals = &endpoint.view().output().recovery.packet_journals;
        assert_eq!(journals.count(Epoch::Application), 0);
    }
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
        let view = client.view();
        let output = view.output();
        assert!(
            output.recovery.packet_journals.flight() <= output.cc.metrics().window(),
            "ordinary output must fit the congestion window",
        );
        if packets.len() == 0 {
            break;
        }
        now = view.send_at(now + Duration::from_nanos(1));
    }
    let output = client.view().output();
    let full = output.recovery.packet_journals.flight();
    let metrics = output.cc.metrics();
    assert!(
        full > 0 && metrics.window() - full < metrics.current_mtu(),
        "closed congestion window: in_flight={full}, cwnd={}",
        metrics.window(),
    );

    for byte in [0x7a, 0x7b] {
        Packets::new(&mut server)
            .try_datagram(vec![byte])
            .expect("ACK stimulus");
    }
    let (packets, result) =
        Packets::new(&mut server).send_into(&mut bytes, &mut ranges, now, 1, 1_200);
    result.expect("ACK stimulus output");
    assert_eq!(packets.len(), 1);
    let journals = &server.view().output().recovery.packet_journals;
    assert_eq!(journals.count(Epoch::Application), 1);
    peer::deliver(Packets::new(&mut client), &mut work, packets, now)
        .map_err(peer::Setup::ClientInput)?;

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
    peer::deliver(Packets::new(&mut server), &mut work, packets, ack_at)
        .map_err(peer::Setup::ServerInput)?;
    let journals = &server.view().output().recovery.packet_journals;
    assert_eq!(journals.count(Epoch::Application), 0);

    let probe_at = client.view().next_timer().expect("client PTO").max(ack_at);
    let (packets, result) =
        Packets::new(&mut server).send_into(&mut bytes, &mut ranges, probe_at, 1, 1_200);
    result.expect("second stimulus");
    assert_eq!(packets.len(), 1);
    peer::deliver(Packets::new(&mut client), &mut work, packets, probe_at)
        .map_err(peer::Setup::ClientInput)?;
    client.try_loss(probe_at).expect("arm client probes");
    let (packets, result) =
        Packets::new(&mut client).send_into(&mut bytes, &mut ranges, probe_at, 3, 1_200);
    result.expect("probes under pressure");
    assert_eq!(packets.len(), 2);
    let mut flight = full;
    for packet in packets {
        flight += packet.len() as u64;
        Packets::new(&mut server)
            .recv(&mut work, packet, probe_at)
            .expect("probe with pending ACK");
    }
    assert_eq!(
        client.view().output().recovery.packet_journals.flight(),
        flight
    );
    assert_eq!(server.view().output().recovery.packet_journals.flight(), 0);

    let (packets, result) =
        Packets::new(&mut server).send_into(&mut bytes, &mut ranges, probe_at, 1, 1_200);
    result.expect("probe ACK");
    assert_eq!(packets.len(), 1);
    peer::deliver(Packets::new(&mut client), &mut work, packets, probe_at)
        .map_err(peer::Setup::ClientInput)?;
    assert_eq!(client.view().output().recovery.packet_journals.flight(), 0);
    Ok(())
}

#[test]
fn retains_probe_prefix() -> Result<(), peer::Setup> {
    use crate::common::suite::peers::config::Parameters as _;
    use dope_quic::conn::{
        life::options::Options,
        output::transmit::{Admission, Error},
    };
    use o3::alloc::Error::Exhausted;

    let Connections(mut server, mut client, mut work) = Connections::try_new(
        Options::try_datagram::<1200>()?,
        Options::try_datagram::<1200>()?,
        cid::Id::try_from([0x72; 8]).map_err(peer::Setup::Id)?,
    )?;
    let mut now = Instant::now() + Duration::from_secs(1);
    let mut sender = Packets::new(&mut client);
    for byte in [1, 2] {
        sender
            .try_datagram(vec![byte])
            .map_err(peer::Setup::ClientDatagram)?;
    }
    let (empty, result) = Tracker::fail_after(0, || sender.send(now));
    assert!(empty.is_empty());
    assert_eq!(
        result,
        Err(Error::Admission(Admission::Packets {
            error: Exhausted,
            requested: 2,
        }))
    );
    assert_eq!(client.view().output().datagrams.len(), 2);
    let mut receiver = Packets::new(&mut server);
    let packets = Admission::Packets {
        error: Exhausted,
        requested: 1,
    };
    let segments = Admission::Segments {
        error: Exhausted,
        requested: 1,
    };
    for (split, metadata) in [(false, packets), (true, segments)] {
        let payload = Admission::Payload {
            error: Exhausted,
            requested: 1200,
        };
        for (budget, failure) in [(2, metadata), (3, payload)] {
            if client.view().output().datagrams.is_empty() {
                Packets::new(&mut client)
                    .try_datagram(vec![3])
                    .map_err(peer::Setup::ClientDatagram)?;
            }
            let (warm, result) = Packets::new(&mut client).send(now);
            result.map_err(peer::Setup::ClientOutput)?;
            for mut packet in warm {
                receiver
                    .recv(&mut work, packet.as_mut(), now)
                    .map_err(peer::Setup::ServerInput)?;
            }
            now = client.view().next_timer().expect("probe timeout");
            client.try_loss(now).expect("arm probes");
            let mut sender = Packets::new(&mut client);
            let (mut bytes, mut ranges) = (Vec::new(), Vec::new());
            for expected in [Err(Error::Admission(failure)), Ok(())] {
                let mut owned;
                let (wire, result) = if split {
                    let (mut output, result) = if expected.is_err() {
                        let buffers = (&mut bytes, &mut ranges);
                        Tracker::fail_after(budget, || {
                            let (data, slots) = buffers;
                            sender.send_into(data, slots, now, 2, 1200)
                        })
                    } else {
                        sender.send_into(&mut bytes, &mut ranges, now, 2, 1200)
                    };
                    assert_eq!(output.len(), 1);
                    (output.next().expect("probe"), result)
                } else {
                    let (output, result) = if expected.is_err() {
                        Tracker::fail_after(budget, || sender.send(now))
                    } else {
                        sender.send(now)
                    };
                    assert_eq!(output.len(), 1);
                    owned = output;
                    (owned[0].as_mut(), result)
                };
                assert_eq!(result, expected);
                receiver
                    .recv(&mut work, wire, now)
                    .map_err(peer::Setup::ServerInput)?;
                if split {
                    assert_eq!(bytes.len(), usize::from(ranges[0].end));
                }
            }
            let (acks, result) = receiver.send(now);
            result.map_err(peer::Setup::ServerOutput)?;
            peer::deliver(Packets::new(&mut client), &mut work, acks, now)
                .map_err(peer::Setup::ClientInput)?;
            assert_eq!(client.view().output().recovery.packet_journals.flight(), 0);
        }
    }
    Ok(())
}
