use crate::{
    app,
    common::{far, rfc, wire},
};
use dope_quic::stream;

/// RFC 9001, A.4
#[test]
fn vector() {
    use crate::common::cipher;
    let first = rfc::Cid::new(&0x8394_c8f0_3e51_5708_u64.to_be_bytes());
    let retry = b"\xff\0\0\0\x01\0\x08\xf0\x67\xa5\x50\x2a\x42\x62\xb5token";
    let tag = b"\x04\xa2\x65\xba\x2e\xff\x4d\x82\x90\x58\xfb\x3f\x0f\x24\x96\xba";
    assert_eq!(cipher::tag(&first, retry), *tag);
}

/// our dialer ignores a truncated or altered Retry
struct Tag;
impl wire::Play for Tag {
    fn play(self, net: &mut wire::Wire<'_, '_, '_>) {
        use crate::dial::{come, pair, token};
        net.pass();
        let flight = net.sent();
        let (first, client) = pair(&flight[0].bytes);
        let next = rfc::Cid::from(0x77);
        let retry = token(first, client, next);
        for at in 0..retry.len() {
            for bit in 0..8 {
                let mut bent = retry.clone();
                bent[at] ^= 1 << bit;
                // the low four bits of the first byte are unused, but the tag covers them
                come(net, &bent);
            }
            if at != 0 {
                come(net, &retry[..at]);
            }
            assert!(net.sent().is_empty(), "{at}");
        }
        come(net, &retry);
        let again = net.sent();
        assert!(again.iter().all(|sent| pair(&sent.bytes) == (next, client)));
        assert_eq!(again.len(), flight.len());
        assert_eq!(net.drive.work.host.closed, [""; 0]);
    }
}

#[test]
fn tag() {
    wire::run(Tag, Some(stream::Side::Server));
}

/// a server with so many open handshakes that it sends a Retry
fn ask(net: &mut wire::Wire<'_, '_, '_>) -> (far::Far, rfc::Cid, Vec<u8>) {
    use crate::{
        app::crowd,
        common::{
            cipher::TAG,
            far::{guest, params},
        },
    };
    crowd(net);
    let mut peer = guest(params(), 64);
    let first = peer.end.to;
    let (_, token) = app::proof(&mut peer, net);
    let time = (net.now.ns() / 1_000_000_000) as u32;
    let body = [&time.to_be_bytes()[..], &[8], first.as_ref()].concat();
    assert_eq!(token[..13], body);
    assert_eq!(token.len(), 13 + TAG);
    (peer, first, token)
}

struct Ages(u64);
impl wire::Play for Ages {
    const MEMORY: usize = 4 << 20;

    fn play(self, net: &mut wire::Wire<'_, '_, '_>) {
        let (mut peer, _, token) = ask(net);
        net.after(self.0);
        peer.end.retry(peer.end.to, &token);
        if self.0 <= 14_000 {
            peer.meet::<4>(net);
            assert!(peer.ready.is_some());
        } else {
            let (_, other) = app::proof(&mut peer, net);
            assert_ne!(other, token);
        }
    }
}

#[test]
fn ages() {
    use dope_test::Clock;
    for ms in Clock::AGES {
        for wait in [0, 14_000, 17_000] {
            use crate::common::wire::aged;
            use dope_quic::endpoint::Worker;
            let side = Some(stream::Side::Client);
            aged(Ages(wait), side, Worker::ONE, Clock::up(ms));
        }
    }
}

struct Bits;
impl wire::Play for Bits {
    const MEMORY: usize = 4 << 20;

    fn play(self, net: &mut wire::Wire<'_, '_, '_>) {
        use crate::common::rig::address;
        let (mut peer, _, token) = ask(net);
        let to = peer.end.to;
        let bent = (0..token.len()).map(|at| {
            let mut bent = token.clone();
            bent[at] ^= 1;
            bent
        });
        let cut = (1..token.len()).map(|at| token[..at].to_vec());
        for bad in bent.chain(cut) {
            peer.end.retry(to, &bad);
            app::proof(&mut peer, net);
        }
        let home = peer.from;
        peer.from = address(7);
        peer.end.retry(to, &token);
        app::proof(&mut peer, net);
        peer.from = home;
        peer.end.retry(to, &token);
        peer.meet::<4>(net);
        assert!(peer.ready.is_some());
    }
}

#[test]
fn bits() {
    wire::run(Bits, Some(stream::Side::Client));
}
