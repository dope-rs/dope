use dope::{queue, timer};
use dope_test::play;

mod common;
mod sealed;

const SPOILT: u8 = 0xee;
const NOW: timer::Tick = dope_test::Clock::tick(0);

fn room<'a, 'd>(ring: &'a mut queue::Ring<'d, play::Engine>) -> queue::Slots<'a, 'd, queue::One> {
    ring.room().expect("one queue entry")
}

fn land<'a, 'd>(
    ring: &'a mut queue::Ring<'d, play::Engine>,
) -> queue::Batch<'a, 'd, queue::Zero, play::Engine> {
    common::enter(ring);
    ring.batch()
}

#[test]
fn talk() {
    common::run(|ring, net, test| {
        let (slot, lane, tail) = (test.slot, test.lane, test.tail);
        let _ = tail.submit(room(ring), slot);
        common::enter(ring);
        assert_eq!(net.at(1).room(), 5);
        net.at(1).bytes(b"de");
        assert!(net.is_told() && ring.batch::<queue::Zero>().front().is_none());
        let mut batch = land(ring);
        let (tail, n, _) = queue::Half::land(&lane, batch.once().expect("recv").0);
        assert_eq!(n, Ok(2));
        let page = test.front.join(tail, &lane);
        assert_eq!(page.rest(), b"abcde");
        let (front, mut tail) = queue::Half::cut(page);
        let _ = front.submit(room(ring), slot);
        common::enter(ring);
        tail.space().rest()[..2].copy_from_slice(b"fg");
        tail.space().land(2);
        assert_eq!(net.at(1).sent(2), b"ab");
        let mut batch = land(ring);
        let (front, n, _) =
            queue::Half::<_, queue::Send>::land(&lane, batch.once().expect("send").0);
        assert_eq!(n, Ok(2));
        let _ = front.submit(room(ring), slot);
        common::enter(ring);
        assert_eq!(net.at(1).sent(99), b"cde");
        let mut batch = land(ring);
        let (front, _, _) = queue::Half::land(&lane, batch.once().expect("rest").0);
        assert_eq!(front.join(tail, &lane).rest(), b"fg");
    });
}

/// a day that a worker waits for is there at once, but it sleeps over no answer
#[test]
fn hour() {
    common::run(|ring, net, test| {
        use dope::timer::Span;
        const DAY: Span = Span::ms(86_400_000);
        let first = ring.now();
        ring.enter(first, first.after(DAY));
        let next = ring.now();
        assert!(next.since(first) >= DAY);
        let _ = test.tail.submit(room(ring), test.slot);
        common::enter(ring);
        net.at(1).bytes(b"x");
        ring.enter(next, next.after(DAY));
        assert!(ring.now().since(next) < Span::ms(1), "an answer lay there");
        assert!(ring.batch::<queue::Zero>().front().is_some());
    });
}

#[test]
fn peers() {
    common::run(|ring, net, test| {
        use dope::queue::Peer;
        use std::net::SocketAddr;
        let (slot, mut tail) = (test.slot, test.tail);
        let field = ring.lease::<queue::Tag<2>>().expect("peers");
        let (names, mut loans) = field.lane(test.peers, [Peer::BLANK].into_iter());
        let mut peer = loans.next().expect("peer");
        let from = SocketAddr::from(([192, 0, 2, 1], 1234));
        for addr in [Some(from), None] {
            use dope::queue::Accept;
            let slots = room(ring);
            let _ = peer.submit::<Accept, _>(slots, (test.door, slot));
            common::enter(ring);
            assert!(
                net.at(1).is_flying(play::What::Accept) && !net.at(2).is_flying(play::What::Accept)
            );
            net.at(1).come(addr);
            let mut batch = land(ring);
            let result;
            (peer, result, _) = names.settle(batch.once::<_, Accept>().expect("accept").0);
            assert_eq!(result, Ok(()));
            use dope_sys::socket::{
                Domain,
                addr::{Error, HEADER, Internet},
            };
            let unix = Error::Family {
                family: Domain::Unix.raw(),
                actual: HEADER,
            };
            assert_eq!(peer.address().map(Internet::into_std), addr.ok_or(unix));
            let _ = tail.submit(room(ring), slot);
            common::enter(ring);
            net.at(1).bytes(b"x");
            let mut batch = land(ring);
            let n;
            (tail, n, _) = queue::Half::land(&test.lane, batch.once().expect("recv").0);
            assert_eq!(n, Ok(1));
            let _ = room(ring).close(slot);
        }
        assert_eq!(test.front.join(tail, &test.lane).rest(), b"abcxx");
    });
}

#[test]
fn end() {
    common::run(|ring, net, test| {
        let (slot, lane) = (test.slot, test.lane);
        let _ = test.tail.submit(room(ring), slot);
        let _ = test.front.submit(room(ring), slot);
        common::enter(ring);
        assert_eq!(net.count(), 2);
        let _ = room(ring).end::<queue::Tag<1>>(slot, 8);
        let mut batch = land(ring);
        let (tail, read, _) = queue::Half::land(&lane, batch.once().expect("recv").0);
        let (front, sent, _) = queue::Half::land(&lane, batch.once().expect("send").0);
        assert_eq!(read, Ok(0));
        assert!(matches!(sent, Err(dope_sys::ring::Transfer::Closed(_))));
        assert_eq!(&front.join(tail, &lane).get()[3..], &[SPOILT; 5]);
        let (end, _) = batch.once::<queue::Tag<1>, queue::Shut>().expect("end");
        assert!(matches!(end.read(), (8, Ok(()), _)));
        let _ = room(ring).close(slot);
        common::enter(ring);
        assert!(ring.batch::<queue::Zero>().front().is_none() && net.count() == 0);
        assert_eq!(net.log()[2..], [play::What::End, play::What::Close]);
    });
}

#[test]
fn late() {
    common::run(|ring, net, test| {
        use libc::EPIPE;
        let (slot, lane) = (test.slot, test.lane);
        net.late();
        let held = |what| {
            let held = net.at(1).peek(what).expect("flying");
            (held.told, held.bytes)
        };
        let _ = test.tail.submit(room(ring), slot);
        let _ = test.front.submit(room(ring), slot);
        common::enter(ring);
        assert_eq!(held(play::What::Send), (false, b"abc".to_vec()));
        let _ = room(ring).end::<queue::Tag<1>>(slot, 9);
        common::enter(ring);
        assert_eq!(held(play::What::Recv), (true, Vec::new()));
        assert_eq!(held(play::What::Send), (true, b"abc".to_vec()));
        assert!(ring.batch::<queue::Zero>().front().is_none() && net.count() == 3);
        net.at(1).bytes(b"de");
        net.at(1).fail(play::What::Send, EPIPE);
        net.at(1).done(play::What::End);
        let mut batch = land(ring);
        let (tail, read, _) = queue::Half::land(&lane, batch.once().expect("recv").0);
        let (front, sent, _) = queue::Half::land(&lane, batch.once().expect("send").0);
        assert_eq!(read, Ok(2));
        assert!(matches!(sent, Err(dope_sys::ring::Transfer::Closed(_))));
        assert_eq!(front.join(tail, &lane).rest(), b"abcde");
        let (end, _) = batch.once::<queue::Tag<1>, queue::Shut>().expect("end");
        assert!(matches!(end.read(), (9, Ok(()), _)));
        let _ = room(ring).ask::<queue::Shut, queue::Tag<1>>(test.last, 8);
        common::enter(ring);
        assert!(ring.batch::<queue::Zero>().front().is_none());
        net.at(3).done(play::What::Shut);
        let mut batch = land(ring);
        let (shut, _) = batch.once::<queue::Tag<1>, queue::Shut>().expect("shut");
        assert!(matches!(shut.read(), (8, Ok(()), _)));
    });
}

#[test]
fn few() {
    common::run(|ring, net, test| {
        use dope::queue::Poll;
        net.take(Some(1));
        for file in [test.slot, test.door] {
            let _ = room(ring).ask::<Poll, queue::Tag<1>>(file, 7);
        }
        let _ = room(ring).ask::<queue::Shut, queue::Tag<1>>(test.last, 8);
        common::enter(ring);
        assert_eq!(
            net.log(),
            [play::What::Poll, play::What::Poll, play::What::Shut]
        );
        let mut batch = ring.batch::<queue::Zero>();
        let (shut, _) = batch.once::<queue::Tag<1>, queue::Shut>().expect("shut");
        assert!(matches!(shut.read(), (8, Ok(()), _)));
        net.at(2).fail(play::What::Poll, 5);
        net.at(1).done(play::What::Poll);
        let mut batch = land(ring);
        let (poll, _) = batch.once::<queue::Tag<1>, Poll>().expect("poll");
        assert!(matches!(poll.read(), (7, Err(_), _)));
        let (poll, _) = batch.once::<queue::Tag<1>, Poll>().expect("poll");
        assert!(matches!(poll.read(), (7, Ok(()), _)));
        assert!(!net.is_told());
    });
}

#[test]
#[should_panic(expected = "close while flying")]
fn close() {
    common::run(|ring, _, test| {
        let _ = test.tail.submit(room(ring), test.slot);
        common::enter(ring);
        let _ = room(ring).close(test.slot);
        common::enter(ring);
    });
}

#[test]
#[should_panic(expected = "close while flying")]
fn early() {
    common::run(|ring, net, test| {
        let slot = test.slot;
        net.late();
        let _ = test.tail.submit(room(ring), slot);
        let _ = room(ring).end::<queue::Tag<1>>(slot, 8);
        common::enter(ring);
        let slots = room(ring);
        net.at(1).done(play::What::End);
        slots.close(slot);
        common::enter(ring);
    });
}

#[test]
#[should_panic(expected = "Recv on slot 1, which is Over")]
fn over() {
    common::run(|ring, net, mut test| {
        let slot = test.slot;
        net.late();
        let _ = test.tail.submit(room(ring), slot);
        let _ = room(ring).end::<queue::Tag<1>>(slot, 8);
        common::enter(ring);
        let slots = room(ring);
        net.at(1).bytes(b"");
        let (_, tail) = queue::Half::cut(test.rows.next().expect("second"));
        let _ = tail.submit(slots, slot);
        common::enter(ring);
    });
}

#[test]
#[should_panic(expected = "two receives")]
fn recv() {
    common::run(|ring, _, mut test| {
        let slot = test.slot;
        let _ = test.tail.submit(room(ring), slot);
        common::enter(ring);
        let (_, tail) = queue::Half::cut(test.rows.next().expect("second"));
        let _ = tail.submit(room(ring), slot);
        common::enter(ring);
    });
}

#[test]
#[should_panic(expected = "two Send on")]
fn send() {
    common::run(|ring, _, mut test| {
        let slot = test.slot;
        let mut page = test.rows.next().expect("second");
        page.push(b"s").expect("byte");
        let _ = test.front.submit(room(ring), slot);
        let _ = queue::Half::cut(page).0.submit(room(ring), slot);
        common::enter(ring);
    });
}

#[test]
#[should_panic(expected = "which is Closed")]
fn closed() {
    common::run(|ring, _, test| {
        let _ = room(ring).close(test.slot);
        sent(ring, test);
    });
}

#[test]
#[should_panic(expected = "a flight like it")]
fn missing() {
    common::run(|_, net, _| net.at(1).done(play::What::Send));
}

#[test]
#[should_panic(expected = "nobody answers")]
fn untold() {
    common::run(|ring, net, test| {
        use libc::ECANCELED;
        sent(ring, test);
        net.at(1).fail(play::What::Send, ECANCELED);
    });
}

#[test]
#[should_panic(expected = "receive room")]
fn excess() {
    common::run(|ring, net, test| {
        let _ = test.tail.submit(room(ring), test.slot);
        common::enter(ring);
        net.at(1).bytes(b"excess");
    });
}

#[test]
fn pieces() {
    common::run(|ring, net, test| {
        let mut peer = play::Script::new(&net, 1);
        peer.step(b"", b"de");
        peer.step(b"", b"");
        let mut tail = test.tail;
        for n in [1, 1, 0] {
            let _ = tail.submit(room(ring), test.slot);
            common::enter(ring);
            assert!(peer.turn::<false>(NOW, 1).is_continue());
            let mut batch = land(ring);
            let (next, read, _) = queue::Half::land(&test.lane, batch.once().expect("recv").0);
            assert_eq!(read, Ok(n));
            tail = next;
        }
        assert!(peer.turn::<false>(NOW, 1).is_break());
        assert_eq!(test.front.join(tail, &test.lane).rest(), b"abcde");
    });
}

fn sent<'d>(ring: &mut queue::Ring<'d, play::Engine>, test: common::Test<'d>) {
    let _ = test.front.submit(room(ring), test.slot);
    common::enter(ring);
}

#[test]
fn pair() {
    common::run(|ring, net, test| {
        sent(ring, test);
        let mut peer = play::Script::new(&net, 1);
        peer.step(b"a", b"");
        peer.step(b"b", b"");
        assert!(peer.turn::<false>(NOW, 1).is_continue());
        assert!(peer.turn::<false>(NOW, 1).is_break());
        assert_eq!(peer.rest(), b"c");
    });
}

#[test]
#[should_panic(expected = "sent abc for xyz")]
fn wrong() {
    common::run(|ring, net, test| {
        sent(ring, test);
        let mut peer = play::Script::new(&net, 1);
        peer.step(b"xyz", b"");
        let _ = peer.turn::<false>(NOW, 1);
    });
}

#[test]
#[should_panic(expected = "early send")]
fn pause() {
    common::run(|ring, net, test| {
        let mut peer = play::Script::new(&net, 1);
        peer.pause(10);
        assert!(peer.turn::<false>(NOW, 1).is_continue());
        sent(ring, test);
        let _ = peer.turn::<false>(dope_test::Clock::tick(9), 1);
    });
}
