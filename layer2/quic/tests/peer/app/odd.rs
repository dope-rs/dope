use crate::common::{far, rfc, wire};
use dope_quic::stream;

fn first() -> stream::Id {
    use crate::common::far::id;
    use dope_quic::stream::Dir;
    id(stream::Side::Client, Dir::Bi, 0)
}

struct Spent;
impl wire::Play for Spent {
    fn play(self, net: &mut wire::Wire<'_, '_, '_>) {
        let mut peer = far::dial(net, 0);
        let mut ask = [0; 1000];
        ask[..4].copy_from_slice(b"oddU");
        peer.send(net, &[far::part(0, 0, &ask, true)]);
        for _ in 0..8 {
            peer.pass(net);
        }
        assert_eq!(far::heard(&peer), ask.len());
    }
}

#[test]
fn spent() {
    wire::run(Spent, Some(stream::Side::Client));
}

struct Cut(rfc::Frame<'static>);
impl wire::Play for Cut {
    fn play(self, net: &mut wire::Wire<'_, '_, '_>) {
        let mut peer = far::dial(net, 0);
        peer.send(net, &[far::part(0, 0, b"oddW", false)]);
        assert_eq!(net.drive.work.host.odd.turns, 1);
        peer.send(net, &[self.0]);
        for ring in &net.drive.work.host.odd.rings {
            ring.wake();
        }
        peer.pass(net);
        let odd = &net.drive.work.host.odd;
        assert_eq!((odd.turns, odd.lies), (1, 0));
        assert_eq!(net.drive.work.host.closed, [""; 0]);
    }
}

#[test]
fn cut() {
    let id = first();
    let code = 9u8.into();
    let size = 4u8.into();
    for frame in [
        rfc::Frame::Reset { id, code, size },
        rfc::Frame::Stop { id, code },
    ] {
        wire::run(Cut(frame), Some(stream::Side::Client));
    }
}

struct Early;
impl wire::Play for Early {
    fn play(self, net: &mut wire::Wire<'_, '_, '_>) {
        use crate::common::far::frames;
        let mut peer = far::dial(net, 0);
        peer.send(net, &[far::part(0, 0, b"oddT is too long", false)]);
        let is_stop = |frame| matches!(frame, rfc::Frame::Stop { .. });
        assert!(frames(&peer).any(is_stop));
        let reset = rfc::Frame::Reset {
            id: first(),
            code: 5u8.into(),
            size: 16u8.into(),
        };
        peer.send(net, &[reset]);
        for ring in &net.drive.work.host.odd.rings {
            ring.wake();
        }
        peer.pass(net);
        let host = &net.drive.work.host;
        assert_eq!((host.odd.lies, &host.notes.resets[..]), (0, &[first()][..]));
        assert_eq!(far::heard(&peer), b"early".len());
    }
}

#[test]
fn early() {
    wire::run(Early, Some(stream::Side::Client));
}

/// a page that its own ring has called says all of it, though its peer says nothing more
struct Alone;
impl wire::Play for Alone {
    fn play(self, net: &mut wire::Wire<'_, '_, '_>) {
        use crate::common::{echo::answer, far::reply};
        use dope::timer::Span;
        let mut peer = far::dial(net, 0);
        // until the way to him takes three of our windows at once
        peer.send(net, &[far::part(0, 0, b"L64", true)]);
        for _ in 0..8 {
            peer.ack(net);
        }
        peer.heard.clear();
        peer.send(net, &[far::part(1, 0, b"D12", true)]);
        for ring in &net.drive.work.host.odd.rings {
            ring.wake();
        }
        net.rest = Span::ZERO;
        while net.rest == Span::ZERO {
            peer.pass(net);
        }
        reply(&peer, Some(4), &answer(b"D12"), 0, true);
    }
}

#[test]
fn alone() {
    wire::run(Alone, Some(stream::Side::Client));
}
