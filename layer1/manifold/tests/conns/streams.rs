use crate::{common, wrap::ask};
use dope::{queue, timer, wake};
use dope_manifold::{conn, io, keep};
use dope_test::play;
use std::ptr;

/// `N` bells before those of the streams
type Bells<const N: u32> = keep::Table<keep::Plain<()>, N>;

/// one turn of a stream over a wire
fn turn<'d>(
    stream: keep::Stream<'_, 'd, ask::Ask, keep::Plain<u8>>,
    host: &mut ask::Host<'d>,
    wire: &mut play::Wire<'d>,
) -> Result<keep::Said, io::Cause<queue::Full>> {
    let live = stream.live;
    live.turn::<ask::Ask, _>(&mut ask::Ask, &mut (), host, &mut wire.lend())
}

#[test]
fn law() {
    let bell = wake::Bell::new().expect("bell");
    let pass = ask::pass(&bell, conn::Ranks::NONE);
    let seen = (&pass).into();
    let mut host = ask::Host::new(0);
    for (byte, step, ms) in [
        (b'r', io::Step::Read, 10_000),
        (b'2', io::Step::Wait, 501),
        (b'1', io::Step::Wait, 51),
        (b'a', io::Step::Room, 50),
        (b's', io::Step::Spent, 10_001),
        (b'!', io::Step::Rest, u64::MAX),
        (b'c', io::Step::Close, u64::MAX),
    ] {
        let mut work: ask::Many<1> = common::make(&mut host);
        let mut wire = play::Wire::new(bell.wake(0), 64);
        wire.land(&[byte]);
        let stream = work.open(keep::Plain(0), &mut host, &seen).expect("stream");
        let said = turn(stream, &mut host, &mut wire).expect("step");
        assert_eq!(said.pause.step, step);
        assert_eq!(work.due().rest(wire.now).get(), ms);
        if step == io::Step::Read {
            for sec in [9, 18, 27] {
                wire.now = dope_test::Clock::tick(sec * 1_000);
                let mut round = work.round(wire.now);
                assert!(work.next(&mut round).is_none());
                if sec != 27 {
                    wire.land(b"r");
                }
                let stream = work.at(0).expect("alive");
                let _ = turn(stream, &mut host, &mut wire).expect("read");
            }
            wire.now = dope_test::Clock::tick(28_000);
            let mut round = work.round(wire.now);
            let stream = work.next(&mut round).expect("expired");
            let late = turn(stream, &mut host, &mut wire);
            assert!(matches!(late, Err(io::Cause::Late)));
        }
    }
}

/// a stream kept after its first turn equals one opened before it
#[test]
fn stays() {
    let bell = wake::Bell::new().expect("bell");
    let pass = ask::pass(&bell, conn::Ranks::NONE);
    let seen = (&pass).into();
    let mut host = ask::Host::new(0);
    for byte in *b"r21as" {
        let mut wire = play::Wire::new(bell.wake(0), 64);
        let [mut old, mut new]: [ask::Many<2>; 2] = common::make(&mut host);
        wire.land(&[byte]);
        let stream = old.open(keep::Plain(0), &mut host, &seen).expect("stream");
        let said = turn(stream, &mut host, &mut wire)
            .expect("opened")
            .pause
            .step;
        wire.send();
        wire.land(&[byte]);
        let now = wire.now;
        let vacant = new.vacant(&mut host, &seen).expect("place");
        let told = vacant.turn((&mut ask::Ask, &mut ()), &mut host, &mut wire.lend());
        let (told, turned) = told.expect("vacant");
        assert_eq!(told.pause.step, said);
        let stream = turned.goes::<ask::Ask>(keep::Plain(7), (&told, now));
        assert_eq!((stream.at, stream.own.0), (0, 7));
        assert_eq!(old.due(), new.due());
        let ready = [&mut old, &mut new].map(|work| {
            let mut round = work.round(wire.now);
            work.next(&mut round).map(|stream| stream.at)
        });
        assert_eq!(ready[0], ready[1]);
    }
}

#[test]
fn leaves() {
    let bell = wake::Bell::new().expect("bell");
    let purse = ask::purse(1);
    let pass = ask::pass(&bell, purse.ranks(1));
    let seen = (&pass).into();
    let mut host = ask::Host::new(1);
    let mut work: ask::Many<3> = common::make(&mut host);
    let mut wire = play::Wire::new(bell.wake(0), 64);
    assert!(work.open(keep::Plain(0), &mut host, &seen).is_some());
    for run in ["c!", "!", "ccrc", "r"] {
        let mut vacant = work.vacant(&mut host, &seen);
        for byte in run.bytes() {
            wire.land(&[byte]);
            wire.output.end = if byte == b'!' { 64 } else { 0 };
            let first = vacant.take().expect("the one more");
            let told = first.turn((&mut ask::Ask, &mut ()), &mut host, &mut wire.lend());
            assert_eq!(told.is_err(), byte == b'!');
            vacant = told.ok().map(|(_, turned)| turned.over(&mut host));
            wire.send();
        }
        if let Some(vacant) = vacant {
            vacant.leave(&mut host);
        }
        assert_eq!(work.each().count(), 1);
    }
    wire.land(b"r");
    let now = wire.now;
    let vacant = work.vacant(&mut host, &seen).expect("given back");
    let told = vacant.turn((&mut ask::Ask, &mut ()), &mut host, &mut wire.lend());
    let (told, turned) = told.expect("reads");
    let stream = turned.goes::<ask::Ask>(keep::Plain(0), (&told, now));
    assert_eq!(stream.at, 1);
    assert!(work.vacant(&mut host, &seen).is_none());
    assert!(work.open(keep::Plain(0), &mut host, &seen).is_none());
    work.close(1, &mut host);
    assert_eq!(
        work.open(keep::Plain(0), &mut host, &seen)
            .expect("free again")
            .at,
        1
    );
}

#[test]
fn places() {
    let bell = wake::Bell::new().expect("bell");
    let pass = ask::pass(&bell, conn::Ranks::NONE);
    let seen = (&pass).into();
    let mut host = ask::Host::new(9);
    let mut work: ask::Many<4> = common::make(&mut host);
    let mut open = || {
        work.open(keep::Plain(0), &mut host, &seen)
            .map(|stream| stream.at)
    };
    assert_eq!([open(), open(), open()], [Some(0), Some(1), Some(2)]);
    work.close(1, &mut host);
    let mut open = || {
        work.open(keep::Plain(0), &mut host, &seen)
            .map(|stream| stream.at)
    };
    let places = [open(), open(), open()];
    assert_eq!(places, [Some(1), Some(3), None], "the first that is free");
}

/// a reserved place is taken and counts as open
#[test]
fn seats() {
    let bell = wake::Bell::new().expect("bell");
    let pass = ask::pass(&bell, conn::Ranks::NONE);
    let seen = (&pass).into();
    let mut host = ask::Host::new(2);
    let mut work: ask::Many<3> = common::make(&mut host);
    let one = work.seat(&seen).expect("the first");
    assert_eq!(
        work.open(keep::Plain(0), &mut host, &seen)
            .expect("a row")
            .at,
        1
    );
    let two = work.seat(&seen).expect("the third");
    assert!(work.seat(&seen).is_none(), "three are all");
    assert!(work.at(0).is_none() && work.each().count() == 1);
    work.rise(one);
    let one = work.seat(&seen).expect("the first again");
    assert_eq!(work.sit(two, &mut host).begin().stay(keep::Plain(0)).at, 2);
    work.close(1, &mut host);
    assert_eq!(work.sit(one, &mut host).begin().stay(keep::Plain(0)).at, 0);
    work.close(2, &mut host);
    let _ = work.seat(&seen).expect("left where it is");
    host.quit(&mut work);
    let mut open = || {
        work.open(keep::Plain(0), &mut host, &seen)
            .map(|stream| stream.at)
    };
    let places = [open(), open(), open(), open()];
    assert_eq!(places, [Some(0), Some(1), Some(2), None]);
}

#[test]
fn extra() {
    let bell = wake::Bell::new().expect("bell");
    let purse = ask::purse(4);
    let pass = ask::pass(&bell, purse.ranks(1));
    let seen = (&pass).into();
    let mut host = ask::Host::new(4);
    let [mut full, mut next, _third, _fourth]: [ask::Many<100>; 4] = common::make(&mut host);
    let mut wire = play::Wire::new(bell.wake(0), 64);
    wire.output.end = 64;
    let mut refused = 0;
    for _ in 0..100 {
        let Some(stream) = full.open(keep::Plain(0), &mut host, &seen) else {
            refused += 1;
            continue;
        };
        wire.land(b"a");
        let said = turn(stream, &mut host, &mut wire).expect("stall");
        assert_eq!(said.pause.step, io::Step::Room);
    }
    assert_eq!((full.each().count(), refused), (4, 96));
    let mut other = play::Wire::new(bell.wake(101), 64);
    other.land(b"!");
    let first = next.open(keep::Plain(0), &mut host, &seen).expect("first");
    let _ = turn(first, &mut host, &mut other).expect("answer");
    assert_eq!(other.send(), b"504");
    for at in [0, 3] {
        full.close(at, &mut host);
    }
    for _ in 0..2 {
        assert!(full.open(keep::Plain(0), &mut host, &seen).is_some());
    }
    assert!(full.open(keep::Plain(0), &mut host, &seen).is_none());
    host.quit(&mut full);
    let opened = (0..5).filter(|_| next.open(keep::Plain(0), &mut host, &seen).is_some());
    assert_eq!(opened.count(), 3, "what the other gave back");
}

/// a reused slot rings the bells of its new place
#[test]
fn moved() {
    let bell = wake::Bell::new().expect("bell");
    let pass = ask::pass(&bell, conn::Ranks::NONE);
    let seen = (&pass).into();
    let mut host = ask::Host::new(3);
    let rows = wake::At::FIRST.rows(8);
    let mut old: ask::Many<4> = common::make(&mut host);
    let (_, mut new): (Bells<2>, ask::Many<4>) = common::make(&mut host);
    let mut wire = play::Wire::new(bell.wake(rows.at(0)), 64);
    let mut other = play::Wire::new(bell.wake(rows.at(1)), 64);
    for _ in 0..3 {
        assert!(old.open(keep::Plain(0), &mut host, &seen).is_some());
    }
    let last = old.open(keep::Plain(0), &mut host, &seen).expect("fourth");
    let place = ptr::from_ref(last.own);
    let _ = turn(last, &mut host, &mut wire).expect("old");
    old.close(3, &mut host);
    let first = new.open(keep::Plain(0), &mut host, &seen).expect("first");
    assert_eq!(ptr::from_ref(first.own), place);
    let _ = turn(first, &mut host, &mut other).expect("new");
    assert_eq!(bell.within(rows, 0..2), Ok(0));
    assert!(bell.heard(rows, 0).eq([Some(3)]));
    host.ring(&mut old, Some(3));
    let mut round = old.round(wire.now);
    assert!(old.next(&mut round).is_none());
    let mut round = new.round(other.now);
    assert!(new.next(&mut round).is_none());
    assert_eq!(bell.within(rows, 0..2), Ok(1));
    assert!(bell.heard(rows, 1).eq([Some(2)]));
}

#[test]
fn lazy() {
    use dope_manifold::keep::Lazy;
    let bell = wake::Bell::new().expect("bell");
    let pass = ask::pass(&bell, conn::Ranks::NONE);
    let seen = (&pass).into();
    let mut host = ask::Host::new(3);
    let (mut old, mut last): (Lazy<ask::Many<100>>, Bells<1>) = common::make(&mut host);
    let row = last.open(&mut host, timer::Due::NONE).expect("row");
    row.wake(bell.wake(10)).wake();
    let rows = wake::At::from(10).rows(101);
    assert!(bell.heard(rows, 0).eq([Some(100)]), "all that it may have");
    assert_eq!(size_of_val(&old), 16);
    assert!(size_of::<ask::Many<100>>() > 1000);
    assert!(old.get().is_none());
    let place = ptr::from_ref(old.lend(&mut host));
    assert_eq!(ptr::from_ref(old.lend(&mut host)), place);
    assert!(
        old.lend(&mut host)
            .open(keep::Plain(0), &mut host, &seen)
            .is_some()
    );
    host.quit(&mut old);
    assert!(old.get().is_none());
    let (_, mut new): (Bells<2>, Lazy<ask::Many<100>>) = common::make(&mut host);
    host.quit(&mut new);
    assert_eq!(ptr::from_ref(new.lend(&mut host)), place);
    let streams = new.get().expect("made");
    assert_eq!(streams.each().count(), 0);
    let mut wire = play::Wire::new(bell.wake(10), 64);
    let first = streams
        .open(keep::Plain(0), &mut host, &seen)
        .expect("first");
    let _ = turn(first, &mut host, &mut wire).expect("turn");
    let mut heard = bell.heard(rows, 0);
    assert_eq!(heard.next(), Some(Some(2)), "numbered for its new place");
}

#[test]
fn many() {
    let bell = wake::Bell::new().expect("bell");
    let pass = ask::pass(&bell, conn::Ranks::NONE);
    let seen = (&pass).into();
    let rows = wake::At::from(7).rows(104);
    let mut wire = play::Wire::new(bell.wake(7), 64);
    let mut host = ask::Host::new(100);
    type Work<'d> = (Bells<3>, (ask::Many<'d, 100>, Bells<1>));
    let (_, (mut work, mut last)): Work = common::make(&mut host);
    let row = last.open(&mut host, timer::Due::NONE).expect("row");
    row.wake(wire.wake).wake();
    assert!(bell.heard(rows, 0).eq([Some(103)]));
    for at in 0..100 {
        assert_eq!(
            work.open(keep::Plain(0), &mut host, &seen)
                .expect("place")
                .at,
            at
        );
    }
    assert!(work.open(keep::Plain(0), &mut host, &seen).is_none());
    for (first, count) in [(37, 1), (38, 100), (99, 1)] {
        for n in 0..count {
            host.ring(&mut work, Some((first + n) % 100));
        }
        let mut round = work.round(wire.now);
        for n in 0..count {
            let stream = work.next(&mut round).expect("ready");
            let at = (first + n) % 100;
            assert_eq!(stream.at, at as usize);
            let _ = turn(stream, &mut host, &mut wire).expect("turn");
            assert!(bell.heard(rows, 0).eq([Some(3 + at)]) && bell.is_empty());
        }
        assert!(work.next(&mut round).is_none());
    }
}

#[test]
fn starve() {
    let bell = wake::Bell::new().expect("bell");
    let pass = ask::pass(&bell, conn::Ranks::NONE);
    let seen = (&pass).into();
    let mut wire = play::Wire::new(bell.wake(0), 64);
    let mut host = ask::Host::new(1);
    let mut work: ask::Many<2> = common::make(&mut host);
    wire.output.end = 64;
    for name in b"ab" {
        wire.land(&[*name]);
        let stream = work.open(keep::Plain(0), &mut host, &seen).expect("place");
        let _ = turn(stream, &mut host, &mut wire).expect("start");
    }
    wire.send();
    let mut total = [0usize; 2];
    for _ in 0..1000 {
        let mut round = work.round(wire.now);
        let stream = work.next(&mut round).expect("writer");
        let _ = turn(stream, &mut host, &mut wire).expect("send");
        let bytes = wire.send();
        assert_eq!(bytes.len(), 64);
        for byte in bytes {
            total[(byte - b'a') as usize] += 1;
        }
        assert!(total[0].abs_diff(total[1]) <= 64);
    }
}

#[test]
fn stalled() {
    let bell = wake::Bell::new().expect("bell");
    let pass = ask::pass(&bell, conn::Ranks::NONE);
    let seen = (&pass).into();
    let mut wire = play::Wire::new(bell.wake(0), 64);
    let mut host = ask::Host::new(2);
    let mut work: ask::Many<3> = common::make(&mut host);
    for n in 0..3 {
        assert!(work.open(keep::Plain(0), &mut host, &seen).is_some());
        host.ring(&mut work, Some(n));
    }
    let mut round = work.round(wire.now);
    let stream = work.next(&mut round).expect("first");
    wire.land(b"!");
    wire.output.end = 64;
    let stop = turn(stream, &mut host, &mut wire);
    assert!(matches!(stop, Err(io::Cause::Protocol(queue::Full))));
    wire.send();
    let mut round = work.round(wire.now);
    let mut seen = [0; 3];
    while let Some(stream) = work.next(&mut round) {
        seen[stream.at] += 1;
        let _ = turn(stream, &mut host, &mut wire).expect("resume");
    }
    assert_eq!(seen, [1; 3]);
    assert_eq!(wire.send(), b"504");
}

#[test]
fn passed() {
    let bell = wake::Bell::new().expect("bell");
    let pass = ask::pass(&bell, conn::Ranks::NONE);
    let seen = (&pass).into();
    let mut host = ask::Host::new(0);
    let mut work: ask::Many<1> = common::make(&mut host);
    assert!(work.open(keep::Plain(0), &mut host, &seen).is_some());
    for _ in 0..2 {
        host.ring(&mut work, Some(0));
        let mut round = work.round(dope_test::Clock::tick(0));
        assert!(work.next(&mut round).is_some());
        assert!(work.next(&mut round).is_none());
        host.ring(&mut work, None);
        let mut round = work.round(dope_test::Clock::tick(0));
        assert!(work.next(&mut round).is_none());
    }
}

#[test]
fn closed() {
    let bell = wake::Bell::new().expect("bell");
    let pass = ask::pass(&bell, conn::Ranks::NONE);
    let seen = (&pass).into();
    let mut wire = play::Wire::new(bell.wake(0), 64);
    let mut host = ask::Host::new(0);
    let mut work: ask::Many<1> = common::make(&mut host);
    let stream = work.open(keep::Plain(0), &mut host, &seen).expect("place");
    stream.own.0 = 9;
    wire.land(b"a");
    let said = turn(stream, &mut host, &mut wire).expect("start");
    assert_eq!(said.pause.step, io::Step::Room);
    work.close(0, &mut host);
    assert!(work.at(0).is_none());
    host.ring(&mut work, Some(0));
    assert_eq!(
        work.open(keep::Plain(0), &mut host, &seen)
            .expect("again")
            .own
            .0,
        0
    );
    let mut round = work.round(dope_test::Clock::tick(51));
    assert!(work.next(&mut round).is_none());
    assert!(work.due().is_none());
    let stream = work.at(0).expect("blank");
    let _ = turn(stream, &mut host, &mut wire).expect("empty");
    host.quit(&mut work);
    assert_eq!(work.each().count(), 0);
}

#[test]
fn ended() {
    let bell = wake::Bell::new().expect("bell");
    let pass = ask::pass(&bell, conn::Ranks::NONE);
    let seen = (&pass).into();
    let mut wire = play::Wire::new(bell.wake(0), 64);
    let mut host = ask::Host::new(0);
    let mut work: ask::Many<1> = common::make(&mut host);
    let stream = work.open(keep::Plain(0), &mut host, &seen).expect("place");
    stream.own.0 = 9;
    wire.land(b"2");
    let _ = turn(stream, &mut host, &mut wire).expect("start");
    work.end(0, &mut host);
    host.ring(&mut work, Some(0));
    work.opens().call(0);
    let mut round = work.round(dope_test::Clock::tick(1_000));
    assert!(work.next(&mut round).is_none());
    assert!(work.due().is_none());
    assert_eq!(work.at(0).expect("the transport's own").own.0, 9);
    work.close(0, &mut host);
    assert!(work.open(keep::Plain(0), &mut host, &seen).is_some());
    host.ring(&mut work, Some(0));
    let mut round = work.round(wire.now);
    assert!(work.next(&mut round).is_some());
}

/// what a work got outside a turn is there in the next
#[test]
fn job() {
    let bell = wake::Bell::new().expect("bell");
    let pass = ask::pass(&bell, conn::Ranks::NONE);
    let seen = (&pass).into();
    let mut wire = play::Wire::new(bell.wake(0), 64);
    let mut host = ask::Host::new(0);
    let mut work: ask::Many<1> = common::make(&mut host);
    let mut stream = work.open(keep::Plain(0), &mut host, &seen).expect("place");
    stream.live.work().0 = b'1';
    for (ms, step, sent) in [(0, io::Step::Wait, &b""[..]), (51, io::Step::Rest, b"504")] {
        wire.now = dope_test::Clock::tick(ms);
        let mut round = work.round(wire.now);
        assert_eq!(work.next(&mut round).is_some(), ms != 0);
        let stream = work.at(0).expect("open");
        let said = turn(stream, &mut host, &mut wire).expect("turn");
        assert_eq!(said.pause.step, step);
        assert_eq!(wire.send(), sent);
    }
    work.at(0).expect("open").live.work().0 = b'2';
    work.close(0, &mut host);
    let mut stream = work.open(keep::Plain(0), &mut host, &seen).expect("again");
    assert_eq!(stream.live.work().0, 0);
}

#[test]
fn patient() {
    let bell = wake::Bell::new().expect("bell");
    let pass = ask::pass(&bell, conn::Ranks::NONE);
    let seen = (&pass).into();
    let mut wire = play::Wire::new(bell.wake(0), 64);
    let mut host = ask::Host::new(0);
    let mut work: ask::Many<1> = common::make(&mut host);
    work.open(keep::Plain(0), &mut host, &seen).expect("stream");
    work.opens().call(0);
    wire.land(b"p");
    for sec in [0, 10, 20, 30] {
        wire.now = dope_test::Clock::tick(sec * 1_000);
        let mut round = work.round(wire.now);
        let stream = work.next(&mut round).expect("late");
        let said = turn(stream, &mut host, &mut wire).expect("patient");
        assert_eq!(said.pause.step, io::Step::Read);
        assert!(work.next(&mut round).is_none());
        use dope::timer::Span;
        assert_eq!(work.due().rest(wire.now), Span::ms(10_000));
    }
}
