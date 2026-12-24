use crate::common::{far, rfc, wire};
use dope_quic::stream;

fn client(n: u8) -> far::Far {
    let mut peer = far::Far::client(far::params(), n.into());
    peer.ticket = Some([n; 31]);
    peer
}

fn join(net: &mut wire::Wire<'_, '_, '_>, peer: &mut far::Far) {
    peer.meet::<2>(net);
    peer.ack(net);
    peer.heard.clear();
}

fn give(net: &mut wire::Wire<'_, '_, '_>, peer: &mut far::Far, bytes: &[u8]) {
    let packet = peer.seal(&[far::part(0, 0, bytes, true)]);
    peer.give(net, &packet);
}

fn echo(peer: &far::Far, bytes: &[u8]) {
    let mut frames = far::frames(peer).filter(|f| matches!(f, rfc::Frame::Stream { .. }));
    assert_eq!(frames.next(), Some(far::part(0, 0, bytes, true)));
    assert_eq!(frames.next(), None);
}

struct One;
impl wire::Play for One {
    fn play(self, net: &mut wire::Wire<'_, '_, '_>) {
        use std::array::from_fn;
        let mut peer = client(1);
        peer.ticket = Some(from_fn(|i| i as u8));
        join(net, &mut peer);
        assert_eq!(peer.ready.as_ref().expect("parameters").0.mtu, 1421);
        give(net, &mut peer, &[7; 1000]);
        peer.pass(net);
        echo(&peer, &[7; 1000]);
    }
}

#[test]
fn one() {
    wire::run(One, Some(stream::Side::Client));
}

struct Group([usize; 3]);
impl wire::Play for Group {
    fn play(self, net: &mut wire::Wire<'_, '_, '_>) {
        let mut peers: Vec<_> = (0..60).map(client).collect();
        for peer in &mut peers {
            join(net, peer);
        }
        for (i, peer) in peers.iter_mut().enumerate() {
            give(net, peer, &[i as u8; 1000][..self.0[i % 3]]);
        }
        let mut sends = 0;
        let mut count = 0;
        for _ in 0..2 {
            net.pass();
            for batch in net.batches(stream::Side::Server) {
                sends += 1;
                let size = batch.packets[0].1.len();
                let last = batch.packets.len() - 1;
                for (i, (_, bytes)) in batch.packets.into_iter().enumerate() {
                    use crate::common::wire::Sent;
                    assert!(bytes.len() == size || i == last && bytes.len() < size);
                    let peer = &mut peers[usize::from(bytes[0])];
                    let sent = Sent {
                        from: stream::Side::Server,
                        to: batch.to,
                        bytes,
                    };
                    peer.check(&sent);
                    peer.open(&sent, net);
                    count += 1;
                }
            }
            if count == peers.len() || self.0 == [1000; 3] {
                break;
            }
        }
        assert_eq!(count, peers.len(), "{sends} sends");
        for (i, peer) in peers.iter().enumerate() {
            echo(peer, &[i as u8; 1000][..self.0[i % 3]]);
        }
        if self.0 == [1000; 3] {
            assert!(
                sends <= count / 32 + 1,
                "{sends} sends for {count} datagrams"
            );
        }
    }
}

#[test]
fn many() {
    wire::run(Group([1000; 3]), Some(stream::Side::Client));
}

#[test]
fn mixed() {
    wire::run(Group([1000, 500, 250]), Some(stream::Side::Client));
}

struct Apart;
impl wire::Play for Apart {
    fn play(self, net: &mut wire::Wire<'_, '_, '_>) {
        let mut peers = [client(0), client(0)];
        peers[1].ticket = Some([1; 31]);
        for _ in 0..4 {
            for peer in &mut peers {
                peer.shake(net);
            }
            net.pass();
            for sent in net.sent() {
                let peer = &mut peers[usize::from(sent.bytes[0])];
                peer.check(&sent);
                peer.open(&sent, net);
            }
        }
        assert_eq!(net.drive.work.host.opened, [0, 2]);
        assert_ne!(peers[0].end.to, peers[1].end.to);
        for (i, peer) in peers.iter_mut().enumerate() {
            give(net, peer, &[i as u8]);
            peer.pass(net);
            echo(peer, &[i as u8]);
        }
    }
}

#[test]
fn apart() {
    wire::run(Apart, Some(stream::Side::Client));
}

struct Reset;
impl wire::Play for Reset {
    fn play(self, net: &mut wire::Wire<'_, '_, '_>) {
        let mut peer = client(5);
        join(net, &mut peer);
        let said = &peer.ready.as_ref().expect("peer").0;
        let token = said.ids.reset.expect("token");
        let close = rfc::Frame::Close {
            app: true,
            code: 7u8.into(),
            reason: &[],
        };
        peer.send(net, &[close]);
        net.after(10_000);
        net.pass();
        give(net, &mut peer, &[8; 32]);
        net.pass();
        let [sent]: [_; 1] = net.sent().try_into().expect("one reset");
        peer.check(&sent);
        assert_eq!(sent.bytes.len(), 31 + 42);
        assert_eq!(sent.bytes[31] & 0xc0, 0x40);
        assert_eq!(sent.bytes[31 + 26..], token);
    }
}

#[test]
fn reset() {
    wire::run(Reset, Some(stream::Side::Client));
}

struct Retry;
impl wire::Play for Retry {
    const MEMORY: usize = 4 << 20;

    fn play(self, net: &mut wire::Wire<'_, '_, '_>) {
        use crate::common::far::asked;
        for n in 0..64 {
            let mut guest = client(n);
            guest.shake(net);
            guest.pass(net);
            assert!(guest.ready.is_some());
        }
        let mut peer = far::Far::client(far::params(), 64);
        peer.ticket = Some([1; 31]);
        peer.shake(net);
        let (_, token) = asked(&mut peer, net);
        let id = peer.end.to;
        peer.end.retry(id, &token);
        let hello = peer.end.hello(net.now);
        for page in &hello {
            peer.give(net, page);
        }
        join(net, &mut peer);
        peer.end.to = id;
        peer.ticket = Some([2; 31]);
        for page in &hello {
            peer.give(net, page);
        }
        assert_ne!(asked(&mut peer, net).1, token);
        assert_eq!(net.drive.work.host.opened, [0, 1]);
    }
}

#[test]
fn retry() {
    wire::run(Retry, Some(stream::Side::Client));
}

struct Moved;
impl wire::Play for Moved {
    fn play(self, net: &mut wire::Wire<'_, '_, '_>) {
        let mut peer = client(0);
        join(net, &mut peer);
        peer.ticket = Some([1; 31]);
        give(net, &mut peer, &[9; 1000]);
        net.pass();
        let mut pair = [None; 2];
        let mut answers = Vec::new();
        for sent in net.sent() {
            let i = usize::from(sent.bytes[0]);
            assert_eq!(&sent.bytes[..31], &[i as u8; 31]);
            assert_eq!(sent.to, peer.from);
            peer.open(&sent, net);
            let heard = peer.heard.pop().expect("1-RTT");
            let frames = heard.frames();
            if let [rfc::Frame::Ask(data), rfc::Frame::Padding] = frames[..] {
                assert_eq!(pair[i].replace(data), None);
            } else {
                assert!(frames.contains(&far::part(0, 0, &[9; 1000], true)));
                answers.push(i);
            }
        }
        let [old, new] = pair.map(|data| data.expect("challenge"));
        assert_ne!(old, new);
        assert_eq!(answers, [1], "answer went to the old ticket");
    }
}

#[test]
fn moved() {
    wire::run(Moved, Some(stream::Side::Client));
}

struct Path;
impl wire::Play for Path {
    fn play(self, net: &mut wire::Wire<'_, '_, '_>) {
        let mut peers: Vec<_> = (0..10).map(client).collect();
        for peer in &mut peers {
            join(net, peer);
        }
        give(net, &mut peers[0], b"L256");
        let mut total = 0;
        for i in 1..10 {
            give(net, &mut peers[i], &[i as u8]);
            net.pass();
            for sent in net.sent() {
                let peer = &mut peers[usize::from(sent.bytes[0])];
                peer.check(&sent);
                peer.open(&sent, net);
            }
            echo(&peers[i], &[i as u8]);
            let large = &mut peers[0];
            for packet in large.heard.drain(..) {
                for frame in packet.frames() {
                    if let rfc::Frame::Stream { bytes, .. } = frame {
                        total += bytes.len();
                    }
                }
            }
            if i % 2 == 0 {
                large.turn(net, &[]);
            }
        }
        assert!((1..256 * 1024).contains(&total));
    }
}

#[test]
fn path() {
    wire::run(Path, Some(stream::Side::Client));
}
