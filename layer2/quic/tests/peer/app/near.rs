use crate::common::wire;

struct Near<'a> {
    near: Option<usize>,
    out: &'a mut Vec<String>,
}

impl wire::Play for Near<'_> {
    fn play(self, net: &mut wire::Wire<'_, '_, '_>) {
        use crate::common::far::{connect, heard, params};
        net.drive.work.host.mode.near = self.near;
        let mut said = params();
        said.data = 1 << 30;
        said.stream = [1 << 30; 3];
        let mut peer = connect(net, said);
        peer.ack(net);
        let mut index = 0;
        for round in 0..300 {
            let asks: Vec<_> = (0..1 + round % 8).map(|at| ask(round, at)).collect();
            let frames: Vec<_> = (index..)
                .zip(&asks)
                .map(|(index, ask)| {
                    use crate::common::far::part;
                    part(index, 0, ask, true)
                })
                .collect();
            index += asks.len() as u64;
            peer.send(net, &frames);
            if round % 3 == 0 {
                peer.ack(net);
            }
            net.after(1);
        }
        for _ in 0..50 {
            peer.ack(net);
            net.after(1);
        }
        let bytes = heard(&peer);
        assert!(bytes > 300_000, "{bytes}");
        assert!(
            net.drive.work.host.closed.is_empty(),
            "{:?}",
            net.drive.work.host.closed
        );
        for packet in &peer.heard {
            let frames = packet.frames();
            self.out.push(format!("{} {frames:?}", packet.size));
        }
    }
}

fn ask(round: usize, at: usize) -> Vec<u8> {
    let size = 2 + (round * 37 + at * 101) % 150;
    let text = |second| [&[b'S', second], &vec![b'x'; size][..]].concat();
    match (round + at) % 7 {
        0 => b"S2".to_vec(),
        1 if round.is_multiple_of(5) => b"S1".to_vec(),
        2 => text(b'S'),
        3 => text(b'P'),
        _ => text(b'a'),
    }
}

#[test]
fn same() {
    use crate::common::wire::run;
    use dope_quic::stream::Side;
    let [mut plain, mut near] = [Vec::new(), Vec::new()];
    let out = &mut plain;
    run(Near { near: None, out }, Some(Side::Client));
    for more in [0, 1, 40, 700, 5000] {
        near.clear();
        let (out, more) = (&mut near, Some(more));
        run(Near { near: more, out }, Some(Side::Client));
        assert_eq!(plain.len(), near.len());
        for (at, (plain, near)) in plain.iter().zip(&near).enumerate() {
            assert_eq!(plain, near, "packet {at}, {more:?}");
        }
    }
}
