use crate::{common, lane, rows};
use dope::{queue, timer};
use dope_manifold::{desk, io, keep, post};
use dope_sys::socket::addr;
use dope_test::play;

struct Ask;

impl<'d> io::Protocol<'d> for Ask {
    type Host = common::Host<'d, 1>;
    type Hold = ();
    type Work = desk::Wait<'d, lane::Pool<1>>;
    type Load = &'d [u8];
    type Error = queue::Full;
    const RX: usize = 32;
    const TX: usize = 32;
    const DUPLEX: bool = true;
    const FIRST: bool = false;

    fn open(_: &mut Self::Host, _: &mut (), _: io::Origin) -> Self {
        Self
    }

    fn turn<'w, O: io::Out<'w, Self::Load>>(
        &mut self,
        io::Turn {
            host,
            work,
            io: wire,
            ..
        }: io::Turn<'_, 'w, 'd, Self, O>,
    ) -> Result<io::Pause, Self::Error> {
        use dope_manifold::desk::Look;
        match work.keep().look(&host.desk) {
            Look::Idle(idle) => {
                if let Some(query) = wire.input.take(1).map(|b| b[0]) {
                    idle.ask(&mut host.desk, wire.seen.wake(), query);
                } else {
                    wire.seen.wake().wake();
                }
                Ok(io::Step::Wait.into())
            }
            Look::Busy(_) => Ok(io::Step::Wait.into()),
            Look::Done(answer, mut busy) => {
                answer.expect("reply");
                wire.out.space().put(&[b'=', busy.take(1)[0]])?;
                busy.end();
                Ok(io::Step::Rest.into())
            }
        }
    }
}

type Streams<'d> = keep::Streams<'d, Ask, common::Flow, 4>;
type Peers<'d> = keep::Table<(Option<(u8, addr::Internet)>, Streams<'d>), 4>;

struct Parts;

impl<'d> rows::Check<'d> for Parts {
    type Work = Peers<'d>;
    fn check(&self, work: &mut Self::Work, host: &mut rows::Host<'d>, seen: &io::Seen<'_, 'd>) {
        if host.turns == 0 {
            let mut pipe = play::Wire::new(seen.wake(), 32);
            for row in 0..2 {
                let member = work.open(host, timer::Due::NONE).expect("peer");
                for at in 0..2 {
                    let flow = common::Flow::default();
                    let stream = member.own.1.open(flow, host, seen).expect("stream");
                    if (row, at) == (1, 1) {
                        let _ = stream
                            .live
                            .turn::<lane::Pool<1>, _>(&mut Ask, &mut (), host, &mut pipe.lend())
                            .expect("wake");
                    }
                }
            }
        } else {
            let member = work.ready().expect("peer");
            assert_eq!(member.row(), 1);
            let streams = &mut member.own.1;
            let mut round = streams.round(seen.now);
            assert_eq!(streams.next(&mut round).expect("stream").at, 1);
            assert!(streams.next(&mut round).is_none());
            assert!(work.ready().is_none());
        }
    }
}

#[test]
fn parts() {
    use crate::rows::{Rows, turns};
    common::rows(Rows(Parts), |t| turns(t, 2));
}

#[derive(Default)]
struct Cable([Option<u32>; 3]);

impl<'d> post::Courier<'d> for Cable {
    type Host = common::Host<'d, 1>;
    type Work = Peers<'d>;
    const RX: usize = 64;
    const TX: usize = 128;
    const UNITS: u32 = 64;

    fn packet<M: post::Post<'d>>(
        &mut self,
        work: &mut Self::Work,
        host: &mut Self::Host,
        packet: &mut post::Packet<'_, 'd>,
        wire: &mut post::Wire<'d, M>,
    ) -> Option<post::Way> {
        let from = packet.from;
        let [name, id, kind, byte] = *packet.bytes() else {
            panic!("packet")
        };
        let known = &mut self.0[usize::from(name - b'A')];
        if kind == b'x' {
            let row = known.take().expect("leaving");
            work.at(row).expect("known").close(host);
            return None;
        }
        let member = match *known {
            Some(row) => work.at(row).expect("known"),
            None => {
                let peer = work.open(host, timer::Due::NONE).expect("new");
                *known = Some(peer.row());
                peer.own.0 = Some((name, from));
                peer
            }
        };
        let streams = &mut member.own.1;
        let at = streams
            .each()
            .find(|(_, flow)| flow.id == id)
            .map(|(at, _)| at);
        if kind == b'd' {
            assert!(at.is_none());
            let flow = common::Flow {
                id,
                sent: Vec::new(),
            };
            let seen = (&wire.pass).into();
            let stream = streams.open(flow, host, &seen).expect("stream");
            let mut pipe = play::Wire::new(wire.wake(), 32);
            pipe.land(&[byte]);
            let said = stream
                .live
                .turn::<lane::Pool<1>, _>(&mut Ask, &mut (), host, &mut pipe.lend())
                .expect("ask");
            assert_eq!(said.pause.step, io::Step::Wait);
            return None;
        }
        let at = at.expect("sent");
        let sent = &mut streams.at(at).expect("stream").own.sent;
        sent.drain(2..2 + usize::from(byte));
        if sent.len() == 2 {
            streams.close(at, host);
            assert!(streams.at(at).is_none());
            host.closed += 1;
        } else {
            assert!(wire.out.space(from).put(sent).is_ok());
        }
        None
    }

    fn turn<M: post::Post<'d>>(
        &mut self,
        work: &mut Self::Work,
        host: &mut Self::Host,
        wire: &mut post::Wire<'d, M>,
    ) -> Result<(), io::Step> {
        let mut pipe = play::Wire::new(wire.wake(), 32);
        while let Some(member) = work.ready() {
            let (peer, streams) = member.own;
            let (name, from) = peer.expect("sender");
            let mut round = streams.round(wire.pass.now);
            while let Some(stream) = streams.next(&mut round) {
                let flow = &mut *stream.own;
                let said = stream
                    .live
                    .turn::<lane::Pool<1>, _>(&mut Ask, &mut (), host, &mut pipe.lend())
                    .expect("answer");
                assert_eq!(said.pause.step, io::Step::Rest);
                flow.sent.extend([name, flow.id]);
                flow.sent.extend(pipe.send());
                let put = wire.out.space(from).put(&flow.sent);
                put.map_err(|queue::Full| io::Step::Room)?;
            }
        }
        Ok(())
    }
}

const ASKS: [(u16, &[u8; 4]); 4] = [
    (5, b"A\x01d1"),
    (5, b"A\x02d2"),
    (6, b"B\x01d3"),
    (6, b"B\x02d4"),
];

fn check(net: &play::Net, port: u16, bytes: &[u8]) {
    let group = net.mail(1).batch(0, None);
    assert_eq!(group.to, common::peer(port));
    assert_eq!(group.packets.len(), 1);
    assert_eq!(group.packets[0].1, bytes);
    assert!(!net.at(1).is_flying(play::What::Packets));
}

#[test]
fn cable() {
    common::rows(Cable::default(), |t| {
        for &(port, bytes) in &ASKS[..3] {
            t.net.mail(1).packet(Some(common::peer(port)), bytes);
        }
        rows::dial(t, b"1\n2\n3\n");
        t.net.mail(1).packet(Some(common::peer(5)), b"A\x01x0");
        t.net.mail(1).packet(Some(common::peer(7)), b"C\x02d4");
        t.pass();
        assert_eq!(t.net.at(2).sent(16), b"4\n");
        t.pass();
        rows::reply(t, b"ab");
        assert!(!t.net.at(1).is_flying(play::What::Packets));
        for (byte, port, answer) in [(b'c', 6, b"B\x01=c"), (b'd', 7, b"C\x02=d")] {
            rows::reply(t, &[byte]);
            check(&t.net, port, answer);
        }
        t.net.mail(1).packet(Some(common::peer(7)), b"C\x02a\x00");
        t.pass();
        check(&t.net, 7, b"C\x02=d");
        t.net.mail(1).packet(Some(common::peer(7)), b"C\x02a\x02");
        t.pass();
        assert_eq!(t.work.host.closed, 1);
        assert!(!t.net.at(1).is_flying(play::What::Packets));
    });
}

#[test]
fn nested() {
    common::rows(Cable::default(), |t| {
        for (port, bytes) in ASKS {
            t.net.mail(1).packet(Some(common::peer(port)), bytes);
        }
        rows::dial(t, b"1\n2\n3\n4\n");
        for (answer, (port, ask)) in (b'a'..).zip(ASKS) {
            rows::reply(t, &[answer]);
            check(&t.net, port, &[ask[0], ask[1], b'=', answer]);
        }
    });
}
