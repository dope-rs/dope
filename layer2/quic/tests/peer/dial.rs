use crate::common::{end, far, rfc, wire};
use dope_quic::stream;

struct Ask(&'static [u8]);

impl wire::Play for Ask {
    fn play(self, net: &mut wire::Wire<'_, '_, '_>) {
        use crate::common::{echo::answer, far::part};
        let mut peer = far::Far::serve(far::params(), net);
        peer.meet::<10>(net);
        peer.heard.clear();
        net.drive.work.host.client.asks.push_back(self.0.to_vec());
        let lost = self.0 == b"L1";
        let start = if lost {
            rfc::Frame::Ping
        } else {
            rfc::Frame::Done
        };
        peer.send(net, &[start]);
        assert!(far::frames(&peer).any(|f| f == part(0, 0, self.0, true)));
        peer.ack(net);
        if lost {
            for ms in [2, 3] {
                net.after(ms);
                net.pass();
                let probes = net.sent();
                assert_eq!(probes.len(), 2);
                for sent in probes {
                    let rfc::Head::Long { level, .. } = rfc::Head::read(&sent.bytes) else {
                        panic!("Handshake probe")
                    };
                    assert_eq!(level, rfc::Level::Hand);
                    peer.open(&sent, net);
                }
                assert!(peer.end.is_ready());
                peer.shake(net);
                peer.pass(net);
            }
            peer.send(net, &[rfc::Frame::Done]);
        }
        let reply = answer(self.0);
        peer.send(net, &[part(0, 0, &reply, true)]);
        assert_eq!(net.drive.work.host.answers, [reply]);
        net.after(25);
        peer.pass(net);
        let top = peer.next - 1;
        assert!(far::frames(&peer).any(|f| matches!(f, rfc::Frame::Ack(a) if a.top() == top)));
        assert!(net.drive.work.host.closed.is_empty());
    }
}

#[test]
fn open() {
    wire::run(Ask(b"hi"), Some(stream::Side::Server));
}

#[test]
fn lost() {
    wire::run(Ask(b"L1"), Some(stream::Side::Server));
}

#[test]
fn ages() {
    use dope_test::Clock;
    for ms in Clock::AGES {
        for ask in [b"hi", b"L1"] {
            use crate::common::wire::aged;
            use dope_quic::endpoint::Worker;
            aged(
                Ask(ask),
                Some(stream::Side::Server),
                Worker::ONE,
                Clock::up(ms),
            );
        }
    }
}

pub(crate) fn come(net: &mut wire::Wire<'_, '_, '_>, bytes: &[u8]) {
    use crate::common::rig::address;
    net.come(stream::Side::Client, address(1), bytes);
    net.pass();
}

pub(crate) fn pair(bytes: &[u8]) -> (rfc::Cid, rfc::Cid) {
    let rfc::Head::Long {
        level, to, from, ..
    } = rfc::Head::read(bytes)
    else {
        panic!("Initial")
    };
    assert_eq!(level, rfc::Level::Initial);
    (to, from)
}

pub(crate) fn token(first: rfc::Cid, to: rfc::Cid, from: rfc::Cid) -> Vec<u8> {
    use crate::common::cipher::tag;
    let mut page = rfc::Head::long(rfc::Level::Hand, (&to, &from), &[], 0);
    page.truncate(page.len() - 2);
    page[0] = 0xf0;
    page.extend_from_slice(b"test");
    page.extend(tag(&first, &page));
    page
}

fn list(first: rfc::Cid, to: rfc::Cid) -> Vec<u8> {
    [
        &[0xc0, 0, 0, 0, 0, 12][..],
        to.as_ref(),
        &[8],
        first.as_ref(),
        &[10, 11, 12, 13],
    ]
    .concat()
}

/// the first packet number and the CRYPTO data of our dialer's Initials
fn hello(flight: &[wire::Sent], ids: (rfc::Cid, rfc::Cid), want: &[u8]) -> (u64, u64, Vec<u8>) {
    use crate::common::cipher::first;
    use dope_tls::rustls::Side;
    let keys = first(&ids.0, Side::Server).remote;
    let mut crypto = Vec::new();
    let mut start = None;
    let mut number = None;
    for sent in flight {
        use crate::common::cipher;
        let page = &sent.bytes;
        let rfc::Head::Long {
            level,
            body,
            to,
            from,
            token,
        } = rfc::Head::read(page)
        else {
            panic!("hello")
        };
        assert_eq!((level, to, from), (rfc::Level::Initial, ids.0, ids.1));
        assert_eq!(&page[token], want);
        let next = number.unwrap_or_default();
        let open = cipher::open((&*keys.header, &*keys.packet), page, body.start, next);
        let open = open.expect("Initial");
        number.get_or_insert(open.number);
        for frame in rfc::Frame::all(&open.frames) {
            if let rfc::Frame::Crypto { offset, bytes } = frame {
                let first = *start.get_or_insert(offset.get());
                assert_eq!(offset.get(), first + crypto.len() as u64);
                crypto.extend_from_slice(bytes);
            }
        }
    }
    (number.expect("hello"), start.expect("CRYPTO"), crypto)
}

fn listen(link: &mut end::End, flight: &[wire::Sent], net: &wire::Wire<'_, '_, '_>) {
    for sent in flight {
        let (got, _) = link.read(&sent.bytes, net.now);
        assert_eq!(got, [end::Got::Fine]);
    }
}

enum Check {
    Retry(bool),
    First,
    Own,
    Trust,
}

impl wire::Play for Check {
    fn play(self, net: &mut wire::Wire<'_, '_, '_>) {
        use crate::common::tls::chain;
        net.pass();
        let mut flight = net.sent();
        let (mut first, client) = pair(&flight[0].bytes);
        let own = 0x99.into();
        let mut said = far::params();
        said.ids.first = Some(first);
        said.ids.own = Some(own);
        let to = 0x77.into();
        match self {
            Self::Retry(valid) => said.ids.retry = valid.then_some(to),
            Self::First => said.ids.first = Some(0x33.into()),
            Self::Own => said.ids.own = Some(0x33.into()),
            Self::Trust => {}
        }
        let config = chain(1, !matches!(self, Self::Trust), None).into();
        let (old, start, crypto) = hello(&flight, (first, client), &[]);
        if matches!(self, Self::Retry(_)) {
            come(net, &token(first, client, to));
            flight = net.sent();
            first = to;
            let (number, offset, bytes) = hello(&flight, (to, client), b"test");
            assert!(number > old);
            assert_eq!((start, offset), (0, 0));
            assert_eq!(bytes, crypto);
        }
        let mut link = end::End::serve(&config, said.write(), first, (client, own));
        listen(&mut link, &flight, net);
        while let Some(page) = link.page(net.now) {
            come(net, &page);
        }
        if matches!(self, Self::Retry(true)) {
            assert_eq!(net.drive.work.host.opened, [1, 0]);
            assert!(net.drive.work.host.closed.is_empty());
            return;
        }
        assert_eq!(net.drive.work.host.opened, [0, 0]);
        let (cause, code) = if matches!(self, Self::Trust) {
            (
                "Client Broken(Tls(InvalidCertificate(BadSignature), 51))",
                0x133u16,
            )
        } else {
            ("Client Broken(Wire(Params, 0))", 8)
        };
        assert_eq!(net.drive.work.host.closed, [cause]);
        let (app, code, reason) = (false, code.into(), Vec::new());
        let want = end::Got::Close { app, code, reason };
        let mut closed = false;
        for sent in net.sent() {
            let (got, _) = link.read(&sent.bytes, net.now);
            closed |= got.contains(&want);
        }
        assert!(closed);
    }
}

#[test]
fn retry() {
    for valid in [true, false] {
        wire::run(Check::Retry(valid), Some(stream::Side::Server));
    }
}

#[test]
fn params() {
    for check in [Check::First, Check::Own] {
        wire::run(check, Some(stream::Side::Server));
    }
}

#[test]
fn trust() {
    wire::run(Check::Trust, Some(stream::Side::Server));
}

enum Ignore {
    Tag,
    Same,
    Twice,
    Late,
    One,
    To,
    From,
    After,
}

impl wire::Play for Ignore {
    fn play(self, net: &mut wire::Wire<'_, '_, '_>) {
        net.pass();
        let mut flight = net.sent();
        let (mut first, client) = pair(&flight[0].bytes);
        let mut want = &[][..];
        if matches!(self, Self::Twice) {
            come(net, &token(first, client, 0x77.into()));
            first = 0x77.into();
            want = b"test";
            flight = net.sent();
        }
        let ids = (first, client);
        let late = matches!(self, Self::Late | Self::After);
        if late {
            use crate::common::tls::server;
            let said = far::params().write();
            let mut link = end::End::serve(&server(None).into(), said, first, (client, first));
            hello(&flight[..1], ids, want);
            listen(&mut link, &flight[..1], net);
            let ack = link.page(net.now).expect("ACK");
            come(net, &ack);
        }
        let at = usize::from(late);
        let (_, start, bytes) = hello(&flight[at..=at], ids, want);
        let mut reply = match self {
            Self::Same => token(first, client, first),
            Self::Tag | Self::Twice | Self::Late => token(first, client, 0x88.into()),
            _ => list(first, client),
        };
        match self {
            Self::Tag => *reply.last_mut().expect("tag") ^= 1,
            Self::One => reply.extend(1u32.to_be_bytes()),
            Self::To => reply[6] ^= 1,
            Self::From => reply[19] ^= 1,
            _ => {}
        }
        come(net, &reply);
        assert!(net.sent().is_empty());
        net.after(if late { 1 } else { 998 });
        net.pass();
        assert!(net.sent().is_empty());
        net.after(1);
        net.pass();
        let (_, offset, probe) = hello(&net.sent(), ids, want);
        assert_eq!((offset, probe), (start, bytes));
        assert!(net.drive.work.host.closed.is_empty());
    }
}

#[test]
fn forged() {
    for case in [Ignore::Tag, Ignore::Same, Ignore::Twice, Ignore::Late] {
        wire::run(case, Some(stream::Side::Server));
    }
}

#[test]
fn lists() {
    for case in [Ignore::One, Ignore::To, Ignore::From, Ignore::After] {
        wire::run(case, Some(stream::Side::Server));
    }
}

fn accept(net: &mut wire::Wire<'_, '_, '_>, ready: bool) -> far::Far {
    let mut said = far::params();
    said.ids.reset = Some([7; 16]);
    let mut peer = far::Far::serve(said, net);
    if ready {
        peer.meet::<10>(net);
        peer.heard.clear();
        peer.send(net, &[rfc::Frame::Done]);
    }
    peer
}

struct Ids;
impl wire::Play for Ids {
    fn play(self, net: &mut wire::Wire<'_, '_, '_>) {
        let mut peer = accept(net, true);
        let [old, new] = [0x99, 0x55].map(|n| rfc::Cid::of(0, n));
        for (prior, id) in [(0u8, old), (1, new)] {
            use dope_quic::codec::Varint;
            let issue = rfc::Frame::Issue {
                index: 1u8.into(),
                prior: prior.into(),
                id: new,
                token: [5; 16],
            };
            come(net, &peer.seal(&[issue]));
            let sent = net.sent();
            assert!(!sent.is_empty());
            peer.heard.clear();
            for sent in sent {
                assert_eq!(rfc::Head::read(&sent.bytes), rfc::Head::Short);
                assert_eq!(&sent.bytes[1..rfc::SHORT], id.as_ref());
                peer.open(&sent, net);
            }
            let retire = rfc::Frame::Retire(Varint::ZERO);
            assert_eq!(far::frames(&peer).any(|f| f == retire), prior == 1);
        }
    }
}

#[test]
fn ids() {
    wire::run(Ids, Some(stream::Side::Server));
}

enum End {
    Initial,
    Peer(bool),
    Reset(bool),
    Quiet,
    Heals,
}

fn next(net: &mut wire::Wire<'_, '_, '_>, low: u64, high: u64) -> (rfc::Cid, rfc::Cid) {
    for ms in 0..=high {
        let flight = net.sent();
        if let Some(sent) = flight.first() {
            assert!(ms >= low, "{ms} < {low}");
            let ids = pair(&sent.bytes);
            assert!(flight.iter().all(|p| pair(&p.bytes) == ids));
            return ids;
        }
        net.after(1);
        net.pass();
    }
    panic!("no attempt by {high} ms")
}

impl wire::Play for End {
    fn play(self, net: &mut wire::Wire<'_, '_, '_>) {
        let mut peer = accept(net, !matches!(self, Self::Initial));
        let app = matches!(self, Self::Peer(true));
        let close = rfc::Frame::Close {
            app,
            code: 7u8.into(),
            reason: &[],
        };
        let cause = format!("Client Peer {{ app: {app}, code: Varint(7), reason: [] }}");
        let cause = match self {
            Self::Reset(known) => {
                let mut page = [0x40; 42];
                if known {
                    page[1..rfc::SHORT].copy_from_slice(peer.end.to.as_ref());
                }
                come(net, &page);
                assert!(net.drive.work.host.closed.is_empty() && net.sent().is_empty());
                page[26..].fill(7);
                come(net, &page);
                assert_eq!(net.drive.work.host.closed.len(), 1, "known ID: {known}");
                "Client Reset"
            }
            Self::Quiet => {
                peer.send(net, &[rfc::Frame::Ping]);
                peer.ack(net);
                net.after(599_000);
                net.pass();
                assert!(net.drive.work.host.closed.is_empty() && net.sent().is_empty());
                net.after(2000);
                net.pass();
                "Client Late"
            }
            Self::Heals => {
                use std::slice::from_ref;
                net.after(6000);
                come(net, &peer.seal(from_ref(&close)));
                let mut peer = far::Far::serve(far::params(), net);
                peer.meet::<10>(net);
                assert_eq!(net.drive.work.host.opened, [2, 0]);
                peer.send(net, &[rfc::Frame::Done]);
                peer.ack(net);
                net.after(1000);
                come(net, &peer.seal(&[close]));
                let (first, client) = next(net, 0, 0);
                come(net, &list(first, client));
                assert_ne!(next(net, 251, 500).0, first);
                return;
            }
            Self::Initial => {
                come(net, &peer.end.close(7));
                &cause
            }
            Self::Peer(_) => {
                come(net, &peer.seal(&[close]));
                &cause
            }
        };
        assert_eq!(net.drive.work.host.closed, [cause]);
        let low = if matches!(self, Self::Quiet) { 0 } else { 101 };
        assert_ne!(next(net, low, 200).1, peer.end.to);
    }
}

struct Versions;

impl wire::Play for Versions {
    fn play(self, net: &mut wire::Wire<'_, '_, '_>) {
        let (first, client) = next(net, 0, 1);
        come(net, &list(first, client));
        let cause = "Client Peer { app: false, code: Varint(17), reason: [] }";
        assert_eq!(net.drive.work.host.closed, [cause]);
        assert_ne!(next(net, 101, 200).0, first);
    }
}

#[test]
fn versions() {
    wire::run(Versions, Some(stream::Side::Server));
}

#[test]
fn reset() {
    for known in [false, true] {
        wire::run(End::Reset(known), Some(stream::Side::Server));
    }
}

#[test]
fn quiet() {
    wire::run(End::Quiet, Some(stream::Side::Server));
}

#[test]
fn heals() {
    wire::run(End::Heals, Some(stream::Side::Server));
}

#[test]
fn close() {
    for end in [End::Peer(true), End::Peer(false), End::Initial] {
        wire::run(end, Some(stream::Side::Server));
    }
}

struct Silent;
impl wire::Play for Silent {
    fn play(self, net: &mut wire::Wire<'_, '_, '_>) {
        let (mut first, _) = next(net, 0, 1);
        let mut begun = 0;
        let mut limit = None;
        for ms in 1..=60_000 {
            net.after(1);
            net.pass();
            if let Some(why) = net.drive.work.host.closed.pop() {
                assert_eq!(why, "Client Late");
                assert!((2501..=5000).contains(&(ms - begun)));
                assert_eq!(*limit.get_or_insert(ms - begun), ms - begun);
                let (new, _) = next(net, 0, 0);
                assert_ne!(new, first);
                first = new;
                begun = ms;
            } else {
                assert!(net.sent().iter().all(|s| pair(&s.bytes).0 == first));
            }
            assert!(ms - begun < 5000);
        }
    }
}

#[test]
fn silent() {
    wire::run(Silent, Some(stream::Side::Server));
}
