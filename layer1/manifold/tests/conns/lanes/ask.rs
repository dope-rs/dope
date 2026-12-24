use crate::{lanes, wrap::layers};
use dope::timer;
use dope_manifold::io;
use dope_test::play;

pub(super) fn run<P>(count: u32, test: impl FnOnce(&mut lanes::Lab<'_, '_, P>))
where
    P: for<'d> io::Protocol<'d, Host = lanes::App<'d>, Hold = ()>,
{
    use crate::lanes::open;
    use dope_test::play::{Engine, Net};
    let net = Net::new();
    open::<P, Engine>(lanes::peer(1), None, |work| {
        use dope_test::{Clock, play::Lab};
        let mut t = Lab {
            work,
            net,
            now: Clock::tick(0),
        };
        pass(&mut t, 0);
        for i in 0..count {
            t.net
                .at(lanes::CLIENT + i)
                .come(Some(lanes::peer(100 + i as u16)));
            pass(&mut t, 0);
        }
        test(&mut t);
    });
}

pub(super) fn pass<'d, P: io::Protocol<'d, Host = lanes::App<'d>, Hold = ()>>(
    t: &mut lanes::Lab<'_, 'd, P>,
    unread: usize,
) -> timer::Span {
    let rest = t.pass();
    for (slot, left, live) in [
        (lanes::USER, unread, t.work.host.live[0]),
        (lanes::POST, 0, t.work.host.live[1]),
    ] {
        if live.is_some() && left == 0 {
            assert!(
                t.net.at(slot).is_flying(play::What::Recv),
                "unarmed lane {slot}"
            );
        }
    }
    rest
}

pub(super) fn read<'d, P: io::Protocol<'d, Host = lanes::App<'d>, Hold = ()>>(
    t: &mut lanes::Lab<'_, 'd, P>,
    at: u32,
    bytes: &[u8],
) -> timer::Span {
    t.net.at(at).bytes(bytes);
    pass(t, 0)
}

pub(super) fn send<'d, P: io::Protocol<'d, Host = lanes::App<'d>, Hold = ()>>(
    t: &mut lanes::Lab<'_, 'd, P>,
    at: u32,
) -> Vec<u8> {
    let out = t.net.at(at).sent(usize::MAX);
    pass(t, 0);
    out
}

pub(super) fn connect<'d, P: io::Protocol<'d, Host = lanes::App<'d>, Hold = ()>>(
    t: &mut lanes::Lab<'_, 'd, P>,
) {
    t.net.at(lanes::USER).done(play::What::Connect);
    pass(t, 0);
    assert_eq!(send(t, lanes::USER), b"hunter2");
}

pub(super) fn start<'d, P: io::Protocol<'d, Host = lanes::App<'d>, Hold = ()>>(
    t: &mut lanes::Lab<'_, 'd, P>,
    bytes: &[u8],
    query: &[u8],
) {
    read(t, lanes::CLIENT, bytes);
    connect(t);
    assert_eq!(send(t, lanes::USER), query);
}

#[test]
fn desk() {
    run::<lanes::Shop>(4, |t| {
        use dope_manifold::{desk::Miss, io::Cause};
        assert!(!t.net.at(lanes::USER).is_flying(play::What::Connect));
        for i in 0..4 {
            t.net.at(lanes::CLIENT + i).bytes(&[b'0' + i as u8, b'\n']);
        }
        pass(t, 0);
        connect(t);
        assert_eq!(send(t, lanes::USER), b"0\n1\n2\n3\n");
        read(t, lanes::USER, b"100\n101\n102\n");
        for i in 0..3 {
            assert_eq!(
                send(t, lanes::CLIENT + i),
                format!("= {}\n", 100 + i).as_bytes()
            );
        }
        read(t, lanes::USER, b"");
        assert_eq!(send(t, lanes::CLIENT + 3), b"503\n");
        assert_eq!(t.work.host.trace.ends, [Cause::Peer]);
        assert_eq!(t.work.host.trace.errors, [Miss::Lost]);
        assert!((0..3).all(|i| !t.net.at(lanes::CLIENT + i).is_flying(play::What::Send)));
    });
}

#[test]
fn logic() {
    run::<lanes::Shop>(1, |t| {
        t.net.watch();
        start(t, b"1\n", b"1\n");
        for answer in [b"one\n", b"two\n"] {
            read(t, lanes::USER, answer);
            send(t, lanes::CLIENT);
            read(t, lanes::CLIENT, b"2\n");
            assert_eq!(send(t, lanes::USER), b"2\n");
        }
        let mut seen = t.net.trace();
        seen.retain(|line| line != "go");
        let round = [
            "send 2:6, recv 34:512, go",
            "recv 2:512, go",
            "send 34:2, go",
        ];
        assert_eq!(
            seen[..3],
            [
                "connect 34, go",
                "send 34:7, recv 34:512, go",
                "send 34:2, go"
            ]
        );
        assert_eq!(seen[3..], [round, round].concat());
    });
}

#[test]
fn armed() {
    run::<lanes::Shop>(1, |t| {
        start(t, b"1\n", b"1\n");
        let before = t.work.host.trace.turns[0];
        read(t, lanes::USER, b"one\n");
        assert_eq!(t.work.host.trace.turns[0], before + 1);
        assert!(t.work.host.trace.ends.is_empty());
        assert_eq!(send(t, lanes::CLIENT), b"= one\n");
    });
}

#[test]
fn layered() {
    use crate::wrap::layers::Tls;
    run::<Tls<layers::Mux<lanes::Shop, 4>>>(1, |t| {
        use crate::wrap::layers::wrap;
        start(t, &wrap(b"\x01\x025\n\x02\x026\n", 254), b"5\n6\n");
        read(t, lanes::USER, b"55\n");
        assert_eq!(send(t, lanes::CLIENT), wrap(b"\x01\x05= 55\n", 254));
        read(t, lanes::USER, b"66\n");
        assert_eq!(send(t, lanes::CLIENT), wrap(b"\x02\x05= 66\n", 254));
    });
}

#[test]
fn place() {
    run::<lanes::Shop>(1, |t| {
        start(t, b"7\n", b"7\n");
        let (src, told) = t
            .net
            .at(lanes::USER)
            .span(play::What::Recv)
            .expect("lane window");
        assert!(!told);
        read(t, lanes::USER, b"seven\n");
        let (out, told) = t
            .net
            .at(lanes::CLIENT)
            .span(play::What::Send)
            .expect("client page");
        assert!(!told);
        assert_eq!(t.work.host.trace.pages, [(src.start, out.start, 8)]);
        assert_eq!(send(t, lanes::CLIENT), b"= seven\n");
        read(t, lanes::CLIENT, b"8\n");
        assert_eq!(send(t, lanes::USER), b"8\n");
        read(t, lanes::USER, b"eight\n");
        assert_eq!(
            t.net.at(lanes::CLIENT).span(play::What::Send),
            Some((out, false))
        );
        assert_eq!(send(t, lanes::CLIENT), b"= eight\n");
    });
}

#[test]
fn single() {
    run::<layers::Mux<lanes::Shop, 4>>(1, |t| {
        start(t, b"\x01\x021\n\x02\x022\n", b"1\n2\n");
        let before = t.work.host.trace.shops;
        read(t, lanes::USER, b"one\n");
        assert_eq!(t.work.host.trace.shops - before, 1);
        assert_eq!(send(t, lanes::CLIENT), b"\x01\x06= one\n");
    });
}

#[test]
fn lend() {
    run::<layers::Mux<lanes::Shop, 32>>(1, |t| {
        let mut input = Vec::new();
        let mut output = Vec::new();
        let mut batch = String::new();
        for id in 1..=30u8 {
            let q = format!("{id}\n");
            input.extend([id, q.len() as u8]);
            input.extend(q.as_bytes());
            batch.push_str(&q);
            output.extend([id, q.len() as u8 + 2, b'=', b' ']);
            output.extend(q.as_bytes());
        }
        start(t, &input, batch.as_bytes());
        let before = t.work.host.trace.turns[0];
        let sent = t.net.log().len();
        read(t, lanes::USER, batch.as_bytes());
        assert_eq!(t.work.host.trace.turns[0] - before, 1);
        assert_eq!(t.work.host.trace.shops, 60);
        assert_eq!(
            t.net.log()[sent..]
                .iter()
                .filter(|&&op| op == play::What::Send)
                .count(),
            1
        );
        assert_eq!(send(t, lanes::CLIENT), output);
        assert!(!t.net.at(lanes::CLIENT).is_flying(play::What::Send));
    });
}

#[test]
fn order() {
    run::<lanes::Shop>(1, |t| {
        start(t, b"1\n", b"1\n");
        read(t, lanes::USER, b"+12345678\n");
        assert!(!t.net.at(lanes::CLIENT).is_flying(play::What::Send));
        read(t, lanes::USER, b"abcd\n");
        assert_eq!(send(t, lanes::CLIENT), b"= +12345678\nabcd\n");
    });
}

#[test]
fn half() {
    run::<lanes::Pair>(1, |t| {
        start(t, b"?", b"1\n2\n");
        read(t, lanes::USER, b"one");
        t.work.host.half = true;
        t.work.host.live[0].expect("user link").wake();
        pass(t, 3);
        assert!(t.net.at(lanes::USER).is_flying(play::What::Recv));
        assert!(!t.net.at(lanes::CLIENT).is_flying(play::What::Send));
        read(t, lanes::USER, b"two\n");
        assert_eq!(send(t, lanes::CLIENT), b"onetwo\n");
    });
}

#[test]
fn stop() {
    run::<lanes::Pair>(1, |t| {
        start(t, b"?", b"1\n2\n");
        let before = t.work.host.trace.turns[0];
        t.net.at(lanes::USER).bytes(b"+a\n>b\nc\n");
        assert_eq!(pass(t, 2), timer::Span::ZERO);
        assert_eq!(t.work.host.trace.turns[0] - before, 2);
        pass(t, 0);
        assert_eq!(send(t, lanes::CLIENT), b"+a\nc\n>b\n");
    });
}

#[test]
fn chain() {
    run::<lanes::Shop>(1, |t| {
        t.work.host.chain = true;
        let posts = &mut t.work.host.posts;
        posts
            .group(0)
            .expect("posts")
            .aim(posts, &[(&lanes::peer(2)).into()], None);
        pass(t, 0);
        t.net.at(lanes::POST).done(play::What::Connect);
        pass(t, 0);
        assert_eq!(send(t, lanes::POST), b"hunter2");
        read(t, lanes::CLIENT, b"1\n");
        t.net.at(lanes::USER).done(play::What::Connect);
        assert_eq!(pass(t, 0), timer::Span::ZERO);
        assert!(!t.net.at(lanes::POST).is_flying(play::What::Send));
        assert_ne!(pass(t, 0), timer::Span::ZERO);
        assert_eq!(send(t, lanes::POST), b"5\n");
    });
}
