use crate::common::{far, rfc, rig, wire};
use dope_quic::stream;

fn hex(text: &str) -> Vec<u8> {
    use std::str::from_utf8;
    let pairs = text.as_bytes().chunks(2);
    let pairs = pairs.map(|pair| from_utf8(pair).expect("two digits"));
    pairs
        .map(|pair| u8::from_str_radix(pair, 16).expect("hex"))
        .collect()
}

/// checks the test peer's cipher against RFC 9001, A.2 and A.3
#[test]
fn vectors() {
    use crate::common::cipher::{first, open, seal};
    use dope_tls::rustls::Side;
    let keys = first(&0x8394c8f03e515708.into(), Side::Client);
    let head = hex("c000000001088394c8f03e5157080000449e");
    let mut frames = hex(
        "060040f1010000ed0303ebf8fa56f12939b9584a3896472ec40bb863cfd3e868\
         04fe3a47f06a2b69484c00000413011302010000c000000010000e00000b6578\
         616d706c652e636f6dff01000100000a00080006001d00170018001000070005\
         04616c706e000500050100000000003300260024001d00209370b2c9caa47fba\
         baf4559fedba753de171fa71f50f1ce15d43e994ec74d748002b000302030400\
         0d0010000e0403050306030203080408050806002d00020101001c0002400100\
         3900320408ffffffffffffffff05048000ffff07048000ffff08011001048000\
         75300901100f088394c8f03e51570806048000ffff",
    );
    frames.resize(1162, 0);
    let local = (&*keys.local.header, &*keys.local.packet);
    let page = seal(local, head, (2, 4), &frames);
    assert_eq!(page.len(), 1200);
    let front = hex("c000000001088394c8f03e5157080000449e7b9aec34");
    assert_eq!(page[..22], front);
    assert_eq!(page[1184..], hex("e221af44860018ab0856972e194cd934"));

    let page = hex(
        "cf000000010008f067a5502a4262b5004075c0d95a482cd0991cd25b0aac406a\
         5816b6394100f37a1c69797554780bb38cc5a99f5ede4cf73c3ec2493a1839b3\
         dbcba3f6ea46c5b7684df3548e7ddeb9c3bf9c73cc3f3bded74b562bfb19fb84\
         022f8ef4cdd93795d77d06edbb7aaf2f58891850abbdca3d20398c276456cbc4\
         2158407dd074ee",
    );
    let remote = (&*keys.remote.header, &*keys.remote.packet);
    let open = open(remote, &page, 18, 0).expect("open");
    assert_eq!((open.first, open.number), (0xc1, 1));
    let want = hex(
        "02000000000600405a020000560303eefce7f7b37ba1d1632e96677825ddf739\
         88cfc79825df566dc5430b9a045a1200130100002e00330024001d00209d3c94\
         0d89690b84d08a60993c144eca684d1081287c834d5311bcf32bb9da1a002b00\
         020304",
    );
    assert_eq!(open.frames, want);
}

fn flips(page: &[u8], count: usize) -> impl Iterator<Item = Vec<u8>> {
    (0..8 * count).map(|bit| {
        let mut bad = page.to_vec();
        bad[bit / 8] ^= 1 << (bit % 8);
        bad
    })
}

/// an Initial with each bit flipped; without the fixed bit it is read as prefixed by a ticket
struct Forged(stream::Side);
impl wire::Play for Forged {
    fn play(self, net: &mut wire::Wire<'_, '_, '_>) {
        let (mut peer, count) = match self.0 {
            stream::Side::Client => (far::Far::client(far::params(), 0), 1200),
            stream::Side::Server => (far::Far::serve(far::params(), net), 0),
        };
        let page = peer.end.page(net.now).expect("an Initial");
        let rfc::Head::Long { level, body, .. } = rfc::Head::read(&page) else {
            panic!("an Initial")
        };
        assert_eq!(level, rfc::Level::Initial);
        for (at, bad) in flips(&page, count.max(body.end)).enumerate() {
            peer.give(net, &bad);
            if at % 16 != 15 {
                continue;
            }
            net.pass();
            for sent in net.sent() {
                let is_list = sent.bytes[1..5] == [0; 4];
                let is_bare = is_list || sent.bytes[0] & 0x40 != 0;
                let bytes = &sent.bytes[if is_bare { 0 } else { 31 }..];
                let is_retry = bytes[0] & 0xf0 == 0xf0;
                let is_reset = bytes[0] & 0x80 == 0;
                assert!(is_list || is_retry || is_reset, "bit {at}: {bytes:02x?}");
            }
        }
        net.pass();
        let closed = &net.drive.work.host.closed;
        assert!(closed.iter().all(|how| how == "Server Spare"), "{closed:?}");
        assert!(peer.ready.is_none());
        assert_eq!(net.drive.work.host.opened, [0, 0]);
        net.sent();
        peer.give(net, &page);
        peer.meet::<5>(net);
        assert!(peer.ready.is_some());
    }
}

#[test]
fn forged() {
    for side in [stream::Side::Client, stream::Side::Server] {
        wire::run(Forged(side), Some(side));
    }
}

/// a header of each type, and the number of zeros after it
const CASES: [(&str, usize); 7] = [
    ("40000000000102030405060708", 20),
    ("c00000000101aa01bb02ccdd14", 20),
    ("d00000000101aa01bb14", 20),
    ("e00000000101aa01bb4014", 20),
    ("ff0000000101aa01bbcc", 16),
    ("c00000000001aa01bb00000001", 0),
    ("c00000000201aa01bb", 0),
];

/// headers without a connection: only an unknown version is answered, and only from 1200 bytes on
struct Kinds;
impl wire::Play for Kinds {
    fn play(self, net: &mut wire::Wire<'_, '_, '_>) {
        net.pass();
        net.sent();
        let mut junk = net.drive.work.host.notes.tally.junk;
        for (at, (raw, tail)) in CASES.into_iter().enumerate() {
            for size in [0, 1200] {
                let mut page = hex(raw);
                page.resize((page.len() + tail).max(size), 0);
                for (end, home) in [
                    (stream::Side::Server, rig::address(9)),
                    (stream::Side::Client, rig::address(1)),
                ] {
                    net.come(end, home, &page);
                    net.pass();
                    let sent = net.sent();
                    let serves = end == stream::Side::Server;
                    let is_told = serves && size != 0 && matches!(at, 0 | 6);
                    assert_eq!(sent.len(), usize::from(is_told), "{raw} {size}");
                    if is_told && at == 6 {
                        let want = hex("0000000001bb01aa00000001");
                        assert_eq!(sent[0].bytes[1..], want);
                    }
                    junk += u64::from(!is_told);
                    assert_eq!(net.drive.work.host.notes.tally.junk, junk, "{raw} {size}");
                }
            }
        }
        let host = &net.drive.work.host;
        assert_eq!((host.notes.tally.resets, host.notes.tally.stray), (1, 0));
        assert_eq!(host.closed, [""; 0]);
    }
}

/// an unreadable packet with the second hello behind it in the same datagram
struct Behind(rfc::Level, &'static [u8]);
impl wire::Play for Behind {
    fn play(self, net: &mut wire::Wire<'_, '_, '_>) {
        let Self(level, middle) = self;
        let mut peer = far::Far::client(far::params(), 0);
        let [first, second] = peer.end.hello(net.now);
        peer.give(net, &first);
        net.pass();
        let ids = (&peer.end.to, &peer.end.own);
        let mut page = rfc::Head::long(level, ids, &[], 0);
        let cut = if level == rfc::Level::Initial { 3 } else { 2 };
        page.truncate(page.len() - cut);
        if level == rfc::Level::App {
            page[0] = 0xd0;
        }
        page.extend_from_slice(middle);
        page.extend([0; 20]);
        page.extend(second);
        peer.give(net, &page);
        peer.meet::<5>(net);
        assert!(peer.ready.is_some());
        assert_eq!(net.drive.work.host.notes.tally.junk, 1);
    }
}

/// a Retry with an ID and a token of one byte each
struct Again;
impl wire::Play for Again {
    fn play(self, net: &mut wire::Wire<'_, '_, '_>) {
        use crate::common::{cipher::tag, rfc::Cid};
        net.pass();
        let hello = net.sent();
        let rfc::Head::Long { to, from, .. } = rfc::Head::read(&hello[0].bytes) else {
            panic!("a hello")
        };
        let next = Cid::new(&[0xbb]);
        let mut page = rfc::Head::long(rfc::Level::Hand, (&from, &next), &[], 0);
        page.truncate(page.len() - 2);
        page[0] = 0xff;
        page.push(0xcc);
        page.extend(tag(&to, &page));
        net.come(stream::Side::Client, rig::address(1), &page);
        net.pass();
        let hello = net.sent();
        assert_eq!(hello.len(), 2);
        for sent in hello {
            let rfc::Head::Long { to, token, .. } = rfc::Head::read(&sent.bytes) else {
                panic!("a hello")
            };
            assert_eq!((to, &sent.bytes[token]), (next, &[0xcc][..]));
        }
    }
}

#[test]
fn kinds() {
    wire::run(Kinds, None);
    wire::run(Again, Some(stream::Side::Server));
    for (level, middle) in [
        (rfc::Level::Initial, &[2, 0xcc, 0xdd, 20][..]),
        (rfc::Level::App, &[20]),
        (rfc::Level::Hand, &[0x40, 20]),
    ] {
        wire::run(Behind(level, middle), Some(stream::Side::Client));
    }
}

/// every header truncated, and with each byte replaced by three others; a bare ticket has no packet
struct Cuts;
impl wire::Play for Cuts {
    fn play(self, net: &mut wire::Wire<'_, '_, '_>) {
        net.pass();
        net.sent();
        let mut count = 0;
        for (raw, tail) in CASES {
            let head = hex(raw);
            let mut whole = head.clone();
            whole.resize(head.len() + tail, 0);
            let mut all: Vec<_> = (1..whole.len()).map(|cut| whole[..cut].to_vec()).collect();
            for at in 0..head.len() {
                for byte in [0, 0x7f, 0xff] {
                    let mut bent = whole.clone();
                    bent[at] = byte;
                    all.push(bent);
                }
            }
            for page in all {
                for (end, home) in [
                    (stream::Side::Server, rig::address(9)),
                    (stream::Side::Client, rig::address(1)),
                ] {
                    net.come(end, home, &page);
                    net.pass();
                    count += u64::from(page[0] & 0x40 != 0 || page.len() != 31);
                }
                assert!(net.sent().is_empty(), "{page:02x?} was answered");
            }
        }
        assert_eq!(net.drive.work.host.notes.tally.junk, count);
        assert_eq!(net.drive.work.host.closed, [""; 0]);
        net.drive.work.host.client.ask(b"alive");
        net.until(5000, 1);
        assert_eq!(net.drive.work.host.answers, [b"alive"]);
    }
}

#[test]
fn cuts() {
    wire::run(Cuts, None);
}

/// a packet with a number of `width` bytes, while `next` is expected
struct Number {
    next: u64,
    number: u64,
    width: usize,
}

impl wire::Play for Number {
    fn play(self, net: &mut wire::Wire<'_, '_, '_>) {
        use crate::common::far::{connect, frames};
        const PING: [u8; 4] = [1, 0, 0, 0];
        let mut peer = connect(net, far::params());
        assert_eq!(peer.next, 0);
        let mut next = 0;
        while next < self.next {
            let number = (self.next - 1).min(next + (1 << 31) - 1);
            let page = peer.bent(0, (number, 4), &PING);
            peer.give(net, &page);
            next = number + 1;
        }
        let page = peer.bent(0, (self.number, self.width), &PING);
        peer.give(net, &page);
        net.after(25);
        peer.pass(net);
        let mut told = Vec::new();
        for frame in frames(&peer) {
            use crate::common::rfc::Frame;
            if let Frame::Ack(ack) = frame {
                told.extend(ack.runs);
            }
        }
        assert!(told.contains(&(self.number..self.number + 1)), "{told:?}");
        assert_eq!(net.drive.work.host.notes.tally.junk, 0);
    }
}

#[test]
fn numbers() {
    const BYTE: u64 = 1 << 8;
    const TWO: u64 = 1 << 16;
    const THREE: u64 = 1 << 24;
    const FOUR: u64 = 1 << 32;
    for (next, number, width) in [
        (0, 255, 1),
        (128, 256, 1),
        (BYTE, BYTE + 128, 1),
        (BYTE, 129, 1),
        (0xa82f_30eb, 0xa82f_9b32, 2),
        (TWO, TWO + TWO / 2, 2),
        (TWO, TWO / 2 + 1, 2),
        (THREE, THREE + THREE / 2, 3),
        (THREE, THREE / 2 + 1, 3),
        (FOUR, FOUR + FOUR / 2, 4),
        (FOUR, FOUR / 2 + 1, 4),
    ] {
        let case = Number {
            next,
            number,
            width,
        };
        wire::run(case, Some(stream::Side::Client));
    }
}

struct Versions;
impl wire::Play for Versions {
    fn play(self, net: &mut wire::Wire<'_, '_, '_>) {
        let mut hello = vec![0xc0, 10, 10, 10, 10, 30];
        hello.extend([0xab; 30]);
        hello.resize(1200, 0);
        net.come(stream::Side::Server, rig::address(9), &hello);
        net.pass();
        let [sent]: [_; 1] = net.sent().try_into().expect("a list");
        assert_eq!(sent.to, rig::address(9));
        assert_eq!(sent.bytes[0] & 0x80, 0x80);
        assert_eq!(sent.bytes[1..7], [0, 0, 0, 0, 0, 30]);
        assert_eq!(sent.bytes[7..37], [0xab; 30]);
        assert_eq!(sent.bytes[37..], [0, 0, 0, 1]);
    }
}

#[test]
fn versions() {
    wire::run(Versions, Some(stream::Side::Client));
}
