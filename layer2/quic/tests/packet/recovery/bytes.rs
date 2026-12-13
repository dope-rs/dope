use crate::assert_live;
use crate::common::peer::udp::recv;
use crate::common::suite::drive::{Step, WAIT, once, wait_for};
use crate::common::suite::peers::packet::bytes;
use dope::core::driver::schedule::clock::{Check, Deadline};
use dope_quic::runtime::receive;

use crate::common::suite::peers::config::Parameters as _;

use dope_quic::conn::life::options::Options;

use crate::common::runtime::relay;
use dope_quic::{
    conn::Epoch,
    wire::{frame, varint::VarInt},
};
use std::time::{Duration, Instant};

#[test]
fn accounts_flight() {
    let budget = Duration::from_secs(5);
    relay::Events::try_run::<receive::Adaptive>(
        Options::try_datagram::<1200>().expect("transport options"),
        budget,
        |app, peer, socket, remote, handle, buffer, bound| {
            let mut acked: Option<u64> = None;
            loop {
                while let Some(wire) = recv(socket, remote, buffer).expect("remaining ciphertext") {
                    if let Some(wire) = peer
                        .receive(wire, socket, remote, None)
                        .expect("server long input")
                    {
                        let number = peer
                            .open(wire)
                            .expect("application protection")
                            .number()
                            .get();
                        let frames = bytes::ack(number).expect("received packet number");
                        let packet = peer.packet(&frames).expect("ACK protection");
                        relay::send(socket, remote, None, &packet).expect("ACK send");
                        acked = Some(acked.map_or(number, |pn| pn.max(number)));
                    }
                }
                let mut turn = app.turn(bound).expect("ACK settlement turn");
                if let Some((endpoint, _)) = turn.step() {
                    endpoint.handler().assert_io();
                    let (_, _, view) = endpoint.inspect(handle).expect("server");
                    assert!(view.output().lifecycle.state.is_ready());
                    let journals = &view.output().recovery.packet_journals;
                    if Epoch::ALL
                        .into_iter()
                        .all(|epoch| journals.count(epoch) == 0)
                    {
                        assert_eq!(journals.flight(), 0);
                        let _ = turn.finish().expect("finish ACK observation");
                        break;
                    }
                }
                turn.wait(bound, WAIT).expect("ACK settlement wait");
            }
            for _ in 0..4 {
                let mut at = once(app, bound, WAIT, |Step(mut endpoint, step)| {
                    assert_live(endpoint.connections(step.now()), handle, |mut conn| {
                        for _ in 0..8 {
                            conn.packets()
                                .try_datagram(vec![0x42; 512])
                                .expect("datagram");
                        }
                    });
                    Deadline::from(step.now())
                })
                .expect("datagram admission");
                let guard = Check::new(at.try_add(budget).expect("flight deadline"), "flight");

                let mut packets = Vec::new();
                loop {
                    while let Some(wire) = recv(socket, remote, buffer).expect("flight ciphertext")
                    {
                        if let Some(wire) = peer
                            .receive(wire, socket, remote, None)
                            .expect("server long input")
                        {
                            let bytes = wire.len() as u64;
                            let packet = peer.open(wire).expect("application protection");
                            let number = packet.number().get();
                            if acked.is_none_or(|pn| number > pn)
                                && !packets.iter().any(|&(pn, _)| pn == number)
                            {
                                packets.push((number, bytes));
                            }
                        }
                    }
                    guard.check().expect("flight turn");
                    let mut turn = app.turn(at).expect("flight turn");
                    if let Some((endpoint, step)) = turn.step() {
                        endpoint.handler().assert_io();
                        let (_, _, view) = endpoint.inspect(handle).expect("server");
                        assert!(view.output().lifecycle.state.is_ready());
                        let journals = &view.output().recovery.packet_journals;
                        if !view.output().datagrams.is_empty() {
                            let now = step.now();
                            let release = view.send_at(now.into_raw());
                            at = now.deadline_at(release.min(Instant::now()));
                        } else if journals.count(Epoch::Initial) == 0
                            && journals.count(Epoch::Handshake) == 0
                            && journals.count(Epoch::Application) == packets.len()
                        {
                            let bytes: u64 = packets.iter().map(|&(_, bytes)| bytes).sum();
                            assert_ne!(bytes, 0);
                            assert_eq!(journals.flight(), bytes);
                            let _ = turn.finish().expect("finish flight observation");
                            break;
                        }
                    }
                    turn.wait(at, Duration::ZERO).expect("flight wait");
                }

                packets.sort_unstable_by_key(|&(number, _)| number);
                let (older, &[(first, _), (middle, bytes), (last, _)]) =
                    packets.split_last_chunk::<3>().expect("three packets");
                assert_eq!((first + 1, middle + 1), (middle, last));
                let mut frames = Vec::new();
                for &(number, _) in older {
                    bytes::push_ack(&mut frames, number).expect("older packet");
                }
                frames.push(frame::TYPE_ACK);
                frames.extend_from_slice(VarInt::new(last).expect("last packet").pack().as_ref());
                frames.extend_from_slice(&[0, 1, 0]);
                frames.extend_from_slice(&[0x80, 0, 0, 0]);
                frames.extend_from_slice(&[0xc0, 0, 0, 0, 0, 0, 0, 0]);
                for (count, flight) in [(1, bytes), (0, 0)] {
                    if count == 0 {
                        frames.clear();
                        bytes::push_ack(&mut frames, middle).expect("middle packet");
                    }
                    let packet = peer.packet(&frames).expect("ACK protection");
                    relay::send(socket, remote, None, &packet).expect("ACK send");
                    wait_for(app, at, Duration::ZERO, |Step(endpoint, _)| {
                        guard.check().expect("ACK observation");
                        endpoint.handler().assert_io();
                        let (_, _, view) = endpoint.inspect(handle).expect("server");
                        assert!(view.output().lifecycle.state.is_ready());
                        let journals = &view.output().recovery.packet_journals;
                        let counts = Epoch::ALL.map(|epoch| journals.count(epoch));
                        if counts[2] > count {
                            return false;
                        }
                        assert_eq!(counts, [0, 0, count]);
                        assert_eq!(journals.flight(), flight);
                        true
                    })
                    .expect("ACK accounting");
                }
                acked = Some(last);
            }
        },
    )
    .expect("flight accounting");
}
