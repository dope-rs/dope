pub mod common;

use std::time::{Duration, Instant};

use common::peer;
use common::suite::peers::config;
use dope_quic::conn::{self, output::transmit, wire::packet::Batch};
use dope_test::alloc::Tracker;
use o3::alloc;
use peer::{Pair, Receiver as _};

#[global_allocator]
static ALLOCATOR: Tracker = Tracker::new();

#[test]
fn full_journal_sends_before_retry() {
    use dope_quic::errors::Code;
    use peer::Scope as _;

    let config = peer::Config::new(1024, 33, 0, 33);
    let server = config
        .try_build()
        .expect("server options")
        .into_builder()
        .control::<32>()
        .try_build()
        .expect("bounded control journal");
    let mut pair = Pair::try_new(server, config.try_build().expect("client options"))
        .expect("connected peers");
    let ids: Vec<_> = (0..33)
        .map(|_| {
            let mut send = pair.client.send_streams();
            let id = send.open_uni().expect("stream credit");
            send.send(id, b"x").expect("stream payload");
            id
        })
        .collect();
    let mut now = Instant::now() + Duration::from_secs(1);
    pair.exchange(now, 4).expect("stream delivery");
    for id in ids {
        pair.server.recv().stop(id.id(), Code::ZERO).expect("stop");
    }
    let reset = pair
        .server
        .send_streams()
        .open_uni()
        .expect("reverse stream");
    pair.server
        .send_streams()
        .reset(reset, Code::ZERO)
        .expect("reset");
    for _ in 0..4 {
        now += Duration::from_millis(30);
        pair.exchange(now, 1).expect("send queued stops and retry");
    }
    let mut events = pair.client.poll();
    assert_eq!(
        std::iter::from_fn(|| events.poll_event())
            .filter(|event| matches!(event, peer::Event::Stopped { error_code, .. } | peer::Event::Reset { error_code, .. } if *error_code == Code::ZERO))
            .count(),
        34
    );
    drop(events);
    let stream = pair
        .client
        .send_streams()
        .open_uni()
        .expect("returned slot");
    pair.client
        .send_streams()
        .send(stream, &[0x5a; 33])
        .expect("returned connection credit");
    now += Duration::from_millis(30);
    pair.exchange(now, 2).expect("deferred credit progress");
    assert_eq!(
        pair.server
            .recv()
            .recv_owned(stream.id())
            .expect("new stream")
            .as_deref(),
        Some(&[0x5a; 33][..])
    );
}

#[test]
fn cid_admission_retries_the_whole_group() {
    use common::suite::{
        mux::{dispatch::Capture, paths},
        peers::packet::Session,
    };
    use dope_quic::wire::{frame, varint::VarInt};
    use o3::depot::capacity::{Count, Reason};
    use std::pin::Pin;

    let output = |server: &mut _, peer: &mut Session, at| {
        let mut packets = Vec::new();
        for mut flight in Capture::output(server, at).expect("connection output") {
            for segment in flight.segments_mut() {
                if let Some(mut wire) = peer.receive(segment).expect("peer packet") {
                    packets.push(peer.open(&mut wire).expect("authenticated packet"));
                }
            }
            Pin::new(&mut *server).output().recycle(flight);
        }
        packets
    };
    let (mut peer, mut server, handle, start) = paths::try_wire().expect("established CID peer");
    let mut ack = Vec::new();
    for (number, _) in output(&mut server, &mut peer, start) {
        let number = VarInt::try_from(number).expect("packet number");
        frame::Borrowed::ack(number, VarInt::ZERO, VarInt::ZERO, &[])
            .expect("ACK")
            .encode(&mut ack)
            .expect("ACK encoding");
    }
    let mut packet = peer.packet(&ack).expect("ACK packet");
    paths::Pair::receive(&mut server, paths::CLIENT, &mut packet, start)
        .expect("release initial records");

    let now = start + Duration::from_millis(100);
    paths::Pair::access(&mut server, handle, now, |mut conn| {
        for token in 0_u64..63 {
            conn.path()
                .try_probe(token.to_be_bytes())
                .expect("pending challenge");
        }
    })
    .expect("live connection");
    drop(output(&mut server, &mut peer, now));
    let mut retire = peer
        .packet(&[
            frame::TYPE_RETIRE_CONNECTION_ID,
            1,
            frame::TYPE_RETIRE_CONNECTION_ID,
            2,
        ])
        .expect("two CID retirements");
    paths::Pair::receive(&mut server, paths::CLIENT, &mut retire, now)
        .expect("issue two replacements");
    let view = server.conn(handle).expect("live connection").view();
    let at = view.send_at(now);
    let expected: Vec<_> = view
        .path()
        .local_cids()
        .entries()
        .filter(|(seq, _)| seq.get() >= 4)
        .map(|(_, cid)| cid.to_vec())
        .collect();
    assert_eq!(expected.len(), 2);

    for _ in 0..2 {
        let failure = Tracker::fail_after(0, || Pin::new(&mut server).output().drive_at(at))
            .expect_err("two CID records need more than the remaining slot");
        assert_eq!(
            failure.into_parts(),
            (
                handle,
                transmit::Error::Admission(transmit::Admission::Control {
                    records: Count::new(2),
                    reason: Reason::Allocation(alloc::Error::Exhausted),
                })
            )
        );
        assert!(Pin::new(&mut server).output().drain().next().is_none());
    }

    assert!(
        paths::Pair::access(&mut server, handle, at, |mut conn| {
            conn.path().cancel_probe(0_u64.to_be_bytes())
        })
        .expect("same connection")
    );
    let mut advertised = Vec::new();
    for (_, body) in output(&mut server, &mut peer, at) {
        for frame in frame::Frame::decode_all(&body).expect("valid retry frames") {
            if let frame::View::NewConnectionId { notice, .. } = frame.view() {
                advertised.push(notice.id().as_slice().to_vec());
            }
        }
    }
    assert_eq!(advertised.len(), 2);
    assert!(expected.iter().all(|cid| advertised.contains(cid)));
}

#[test]
fn control_stream_retry() {
    use o3::depot::capacity;
    use peer::Scope as _;

    const TOKEN: [u8; 8] = [0x7b; 8];
    let mut observed = false;
    for budget in 0..32 {
        let Pair {
            mut client,
            mut server,
            mut work,
        } = config::try_packet().expect("established packet pair");
        let stream = {
            let mut send = client.send_streams();
            let stream = send.open_uni().expect("stream credit");
            send.send(stream, &[0x5a; 32]).expect("payload credit");
            send.finish(stream).expect("stream FIN");
            stream
        };
        client
            .with_scope(|mut scope| scope.path().try_probe(TOKEN))
            .expect("path challenge");
        let now = client
            .view()
            .send_at(Instant::now() + Duration::from_secs(1));
        let before = client.view().recovery().in_flight();
        let mut batch = Batch::default();
        let result = Tracker::fail_after(budget, || {
            client.with_scope(|mut scope| scope.output().send_batch(&mut batch, now, 1, 1200))
        });
        if !matches!(
            result,
            Err(transmit::Error::Admission(transmit::Admission::Packet {
                space: conn::Epoch::Application,
                reason: capacity::Reason::Allocation(alloc::Error::Exhausted),
                controls,
                streams,
                ..
            })) if controls.get() > 0 && streams.get() > 0
        ) {
            continue;
        }
        assert!(batch.is_empty(), "joint admission must publish no packet");
        assert_eq!(client.view().recovery().in_flight(), before);
        client
            .with_scope(|mut scope| scope.output().send_batch(&mut batch, now, 1, 1200))
            .expect("retry retains both selections");
        assert_eq!(batch.packets(), 1);
        let next = client.view().send_at(now);
        assert!(next < client.view().next_timer().expect("retry arms PTO"));
        let mut idle = Batch::default();
        client
            .with_scope(|mut scope| scope.output().send_batch(&mut idle, next, 1, 1200))
            .expect("completed selections leave no stale packet");
        assert!(idle.is_empty());
        for wire in batch.iter_mut() {
            server
                .receive(&mut work, wire, now)
                .expect("retry authenticates");
        }
        assert_eq!(
            server
                .recv()
                .recv_owned(stream.id())
                .expect("stream payload"),
            Some(vec![0x5a; 32])
        );
        assert!(
            server
                .stream_state()
                .recv_eof(stream.id())
                .expect("stream FIN")
        );
        assert!(
            server
                .recv()
                .recv_owned(stream.id())
                .expect("drained stream")
                .is_none()
        );
        client
            .receive_from(&mut work, &mut server, next)
            .expect("challenge response");
        assert!(client.view().path().has_token(&TOKEN));
        observed = true;
        break;
    }
    assert!(observed, "no joint packet allocation failure observed");
}
