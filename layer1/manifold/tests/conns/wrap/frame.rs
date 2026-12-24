use crate::{common, wrap::layers};
use dope::{queue, wake};
use dope_manifold::{io, keep};
use dope_test::play;

type Load = &'static [u8];
type Record<'a, O, const HEAD: usize, const TAIL: usize> = io::Frame<'a, O, HEAD, TAIL>;

/// runs a protocol until it rests; returns it, its output and its turns
fn run<'d, P>(
    wake: wake::Wake<'d>,
    input: &[u8],
    land: usize,
    mut load: &'d [u8],
) -> (P, Vec<u8>, usize)
where
    P: io::Protocol<
            'd,
            Host = <layers::Echo as io::Protocol<'d>>::Host,
            Hold = &'d [u8],
            Load = &'d [u8],
            Error = queue::Full,
        >,
{
    let mut wire = play::Wire::new(wake, 256);
    let mut host = keep::Stock::new(0);
    let mut p = P::open(&mut host, &mut load, common::FROM);
    let mut work = common::make(&mut host);
    let (mut out, mut turns) = (Vec::new(), 0);
    let mut rest = input;
    let mut is_read = true;
    loop {
        if is_read {
            let (part, tail) = rest.split_at(land.min(rest.len()));
            wire.land(part);
            rest = tail;
        }
        wire.input.ended = rest.is_empty();
        wire.units = 8;
        turns += 1;
        assert!(turns <= input.len() + 10);
        let said = p.turn(io::Turn {
            hold: &mut load,
            work: keep::Work::Kept(&mut work),
            host: &mut host,
            io: &mut wire.lend(),
        });
        let step = said.expect("turn").step;
        out.extend(wire.send());
        is_read = step == io::Step::Read;
        match step {
            io::Step::Read => assert!(!wire.input.ended),
            io::Step::Rest => {
                assert!(wire.input.ended);
                return (p, out, turns);
            }
            step => assert!(matches!(step, io::Step::Room | io::Step::Spent)),
        }
    }
}

#[test]
fn frames() {
    let bell = dope::wake::Bell::new().expect("bell");
    let wake = bell.wake(0);
    let bytes: Vec<_> = (0..121).collect();
    let (_, want, _) = run::<layers::Echo>(wake, &bytes, 121, &[]);
    assert_eq!(want, bytes);
    for size in 1..=40 {
        let one = layers::wrap(&bytes, size);
        let two = layers::wrap(&one, size);
        for land in 1..=40 {
            let (_, out, _) = run::<layers::Tls<layers::Echo>>(wake, &one, land, &[]);
            assert_eq!(layers::plain(&out), want);
            let (_, out, _) = run::<layers::Tls<layers::Tls<layers::Echo>>>(wake, &two, land, &[]);
            assert_eq!(layers::plain(&layers::plain(&out)), want);
        }
    }
}

#[test]
fn part() {
    let bell = dope::wake::Bell::new().expect("bell");
    let bytes = layers::wrap(b"abcdefgh", 4);
    let (tls, out, turns) = run::<layers::Tls<layers::Echo>>(bell.wake(0), &bytes, 8, &[]);
    assert_eq!(turns, 2);
    assert_eq!(tls.inner.seen, 8);
    assert_eq!(layers::plain(&out), b"abcdefgh");
}

#[test]
fn sealed() {
    let bell = dope::wake::Bell::new().expect("bell");
    let bytes: Vec<_> = (0..1000).map(|n| n as u8).collect();
    let (one, out, turns) = run::<layers::Tls<layers::Echo>>(bell.wake(0), &[], 0, &bytes);
    assert_eq!(turns, 4);
    assert_eq!(out, layers::wrap(&bytes, 254));
    let (two, out, turns) =
        run::<layers::Tls<layers::Tls<layers::Echo>>>(bell.wake(0), &[], 0, &bytes);
    assert_eq!(turns, 4);
    assert_eq!(out, layers::wrap(&layers::wrap(&bytes, 252), 254));
    for c in [one.count, two.inner.count] {
        assert_eq!((c.read, c.wrote, c.direct), (1000, 1000, 1000));
    }
    assert_eq!((two.count.read, two.count.wrote), (1008, 1008));
}

#[test]
fn tight() {
    let bell = dope::wake::Bell::new().expect("bell");
    for size in 1..=64 {
        let mut wire = play::Wire::new(bell.wake(0), size);
        wire.output.bytes.fill(99);
        for (front, step) in [(0, io::Step::Stuck), (1, io::Step::Room)] {
            let mut link = wire.lend();
            if front != 0 {
                assert!(link.out.space().put(&[88]).is_ok());
            }
            let mut top = Record::<_, 2, 4>::new::<Load>(&mut link.out, 1);
            let spare = size - front;
            assert_eq!(
                io::Out::<Load>::space(&mut top).spare(),
                usize::from(spare >= 7)
            );
            if spare < 7 {
                assert_eq!(io::Out::<Load>::space(&mut top).put(&[7]), Err(queue::Full));
                assert_eq!(io::Out::<Load>::tide(&mut top).full(), step);
                assert!(top.seal::<Load>().is_none());
            } else {
                assert_eq!(io::Out::<Load>::space(&mut top).put(&[7]), Ok(()));
                assert_eq!(io::Out::<Load>::space(&mut top).put(&[8]), Err(queue::Full));
                assert_eq!(io::Out::<Load>::tide(&mut top).full(), io::Step::Room);
                let (head, body, tail) = top.seal::<Load>().expect("record");
                assert_eq!(body, &[7]);
                head.fill(1);
                tail.fill(2);
            }
            drop(link);
            let sent = wire.send();
            let body = &sent[front as usize..];
            if spare >= 7 {
                assert_eq!(body, [1, 1, 7, 2, 2, 2, 2]);
            } else {
                assert!(body.is_empty());
            }
            assert!(wire.output.bytes[sent.len()..].iter().all(|b| *b == 99));
            wire.output.bytes.fill(99);
        }
        let mut link = wire.lend();
        let mut outer = Record::<_, 0, 0>::new::<Load>(&mut link.out, 6);
        let mut inner = Record::<_, 2, 4>::new::<Load>(&mut outer, 1);
        assert_eq!(io::Out::<Load>::space(&mut inner).spare(), 0);
    }
}

#[test]
fn half() {
    let bell = dope::wake::Bell::new().expect("bell");
    let mut wire = play::Wire::new(bell.wake(0), 16);
    wire.land(b"lastmore");
    let mut link = wire.lend();
    let mut top = Record::<_, 1, 1>::new::<Load>(&mut link.out, 8);
    assert_eq!(io::Out::<Load>::space(&mut top).put(b"end"), Ok(()));
    io::Out::<Load>::fin(&mut top);
    assert!(top.is_fin());
    assert_eq!(top.seal::<Load>().expect("end").1, b"end");
    let mut front = link.input.front(4).expect("open");
    assert_eq!(front.take(1).expect("one"), b"l");
    assert_eq!(front.bytes(), b"ast");
    assert!(front.take(3).is_some());
    let took = (front.at() - link.input.at()) as usize;
    assert_eq!(took, 4);
    assert!(link.input.take(took).is_some());
    assert_eq!(link.input.bytes(), b"more");
    drop(link);
    assert!(!wire.output.fin);
}

#[test]
fn nested() {
    let bell = dope::wake::Bell::new().expect("bell");
    let mut wire = play::Wire::new(bell.wake(0), 64);
    let mut link = wire.lend();
    let mut top = Record::<_, 3, 1>::new::<Load>(&mut link.out, 64);
    assert_eq!(io::Out::<Load>::space(&mut top).spare(), 60);
    assert_eq!(io::Out::<Load>::space(&mut top).put(&[7; 6]), Ok(()));
    assert_eq!(io::Out::<Load>::space(&mut top).spare(), 54);
    let mut inner = Record::<_, 2, 2>::new::<Load>(&mut top, 64);
    assert_eq!(io::Out::<Load>::space(&mut inner).spare(), 50);
    drop(link);
    assert_eq!(&wire.output.bytes[3..9], &[7; 6]);
}

/// writes behind `end` bytes that the peer has not acknowledged
#[test]
fn acked() {
    use dope::queue::Room;
    use std::num::NonZeroU32;
    let size = NonZeroU32::new(64).expect("page");
    let mut pool = Room::new(NonZeroU32::MIN, size).expect("room");
    let bytes: Vec<_> = (0..192).collect();
    for chunk in 1..=64 {
        let mut page = pool.pages().next().expect("page");
        let mut end = 0;
        let mut sent = 0;
        let mut ack = 0;
        while ack < bytes.len() {
            if sent < bytes.len() {
                use dope::queue::Space;
                let free = 64 - (sent - ack);
                let mut space = Space::new(page.get_mut(), &mut end);
                assert_eq!(space.spare(), free);
                let wrote = space.pour(&bytes[sent..]);
                assert_eq!(wrote, free.min(bytes.len() - sent));
                sent += wrote;
            }
            page.mark(0..end as usize);
            assert_eq!(page.rest(), &bytes[ack..sent]);
            let count = chunk.min(sent - ack);
            page.mark(count..end as usize);
            page.pack();
            end -= count as u32;
            ack += count;
        }
    }
}

#[test]
fn far() {
    let bell = dope::wake::Bell::new().expect("bell");
    let mut wire = play::Wire::new(bell.wake(0), 16);
    wire.land(b"four");
    let mut link = wire.lend();
    for open in [5, u32::MAX as usize, (1 << 32) + 4, usize::MAX] {
        assert!(link.input.front(open).is_none());
    }
    let mut front = link.input.front(4).expect("open");
    assert_eq!(front.take(4).expect("four"), b"four");
    assert!(front.front(1).is_none());
}

#[test]
fn piece() {
    let bell = dope::wake::Bell::new().expect("bell");
    let mut wire = play::Wire::new(bell.wake(0), 16);
    let mut link = wire.lend();
    let load = &b"a load that is longer"[..];
    for (from, most, size) in [(2, 4, 4), (6, usize::MAX, 8)] {
        use o3::data::bytes::Rest;
        let mut rest = Rest::from(load);
        rest.take(from);
        let (head, count) = io::Out::<Load>::frame(&mut link.out, &mut rest, most).expect("room");
        assert_eq!(count, size);
        *head = [b'0' + size as u8, b':'];
        assert_eq!(rest.as_ref(), &load[from + size..]);
    }
    assert!(io::Out::<Load>::frame::<2>(&mut link.out, &mut load.into(), 1).is_err());
    assert_eq!(link.out.tide().full(), io::Step::Room);
    drop(link);
    assert_eq!(wire.send(), b"4:load8: that is");
}

#[test]
fn late() {
    use crate::wrap::ask::{Ask, Host};
    use dope_manifold::io::Protocol as _;
    let bell = dope::wake::Bell::new().expect("bell");
    let mut wire = play::Wire::new(bell.wake(0), 64);
    let mut host = Host::new(1);
    let mut mux = layers::Mux::<Ask, 2>::open(&mut host, &mut (), common::FROM);
    let mut work = common::make(&mut host);
    wire.land(b"\x01\x011\x02\x012");
    let start = wire.now;
    for (ms, left, send, due) in [
        (0, 2, &b""[..], 50),
        (51, 1, b"\x01\x03504", 10000),
        (10001, 0, b"", 0),
    ] {
        use dope_test::Clock;
        wire.now = Clock::tick(ms);
        let said = mux.turn(io::Turn {
            hold: &mut (),
            host: &mut host,
            work: keep::Work::Kept(&mut work),
            io: &mut wire.lend(),
        });
        let said = said.expect("mux");
        assert_eq!(said.step, io::Step::Read);
        if due == 0 {
            assert!(said.due.is_none());
        } else {
            use dope::timer::Span;
            assert_eq!(said.due, start.after(Span::ms(due)));
        }
        assert_eq!(work.each().count(), left);
        assert_eq!(wire.send(), send);
    }
}

/// four streams within a cipher, for all record and landing sizes
#[test]
fn under() {
    let bell = dope::wake::Bell::new().expect("bell");
    let mut text = Vec::new();
    for n in 0..16 {
        text.extend([n % 4, 5, n, n, n, n, n]);
    }
    for record in 1..=40 {
        let bytes = layers::wrap(&text, record);
        for land in 1..=40 {
            use dope_manifold::io::Protocol as _;
            let mut wire = play::Wire::new(bell.wake(0), 256);
            let mut hold = &[][..];
            let mut host = keep::Stock::new(3);
            let mut tls = layers::Tls::<layers::Mux<layers::Echo, 4>>::open(
                &mut host,
                &mut hold,
                common::FROM,
            );
            let mut work = common::make(&mut host);
            let mut out = Vec::new();
            for part in bytes.chunks(land) {
                wire.land(part);
                wire.units = 64;
                let said = tls.turn(io::Turn {
                    hold: &mut hold,
                    work: keep::Work::Kept(&mut work),
                    host: &mut host,
                    io: &mut wire.lend(),
                });
                assert_eq!(said.expect("tls").step, io::Step::Read);
                out.extend(layers::plain(&wire.send()));
            }
            assert_eq!(out, text);
        }
    }
}
