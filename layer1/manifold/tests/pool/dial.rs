use crate::{askers, far, keep, pools, world};
use dope::timer;
use dope_manifold::{desk, io};
use dope_test::play;
use std::ops;

const NOW: timer::Tick = dope_test::Clock::tick(0);

/// the rows that are dialling, with their ports
pub(super) fn calls<U: pools::Bytes>(t: &world::World<'_, '_, U>) -> Vec<(u32, u16)> {
    let rows = 0..t.lab.work.host.lines.len() as u32;
    let calls = rows.filter_map(|row| {
        let call = t.peer(row).peek(play::What::Connect)?;
        Some((row, call.peer?.port()))
    });
    calls.collect()
}

/// connects a row: the questions it then sends
pub(super) fn come<U: pools::Bytes>(t: &mut world::World<'_, '_, U>, row: u32) -> String {
    t.peer(row).done(play::What::Connect);
    t.lab.calm();
    t.got(row)
}

/// refuses the connect of a row
pub(super) fn refuse<U: pools::Bytes>(t: &mut world::World<'_, '_, U>, row: u32) {
    t.peer(row).fail(play::What::Connect, libc::ECONNREFUSED);
    t.lab.calm();
}

/// resets a lane
pub(super) fn reset<U: pools::Bytes>(t: &mut world::World<'_, '_, U>, row: u32) {
    t.peer(row).fail(play::What::Recv, libc::ECONNRESET);
    t.lab.calm();
}

/// closes a lane from the other side
pub(super) fn end<U: pools::Bytes>(t: &mut world::World<'_, '_, U>, row: u32) {
    t.peer(row).bytes(b"");
    t.lab.calm();
}

/// sleeps until the worker dials, and checks that it does not dial early
pub(super) fn wait<U: pools::Bytes>(t: &mut world::World<'_, '_, U>) -> timer::Tick {
    loop {
        let rest = t.lab.calm();
        if !calls(t).is_empty() {
            return t.lab.now;
        }
        assert_ne!(rest, timer::Span::NEVER, "nobody is dialled any more");
        let next = dope_test::Clock::end(t.lab.now, rest);
        t.lab.now = dope_test::Clock::at(next.ns() - 1);
        t.lab.calm();
        assert_eq!(calls(t), []);
        t.lab.now = next;
    }
}

/// the outage of a peer since `since`, by its group and index
pub(super) fn outage(group: u32, place: u32, since: timer::Tick) -> desk::Outage {
    use crate::world::salt;
    desk::Outage::new(since, salt().hash(&(group, place, since.ns())) as u32)
}

/// when a peer is dialled again after a failed dial at `begun`
pub(super) fn due(law: desk::Retry, away: &desk::Outage, begun: timer::Tick) -> timer::Tick {
    dope_test::Clock::end(begun, away.next(law, begun).rest(begun))
}

/// a refusal with this errno
pub(super) fn no(code: i32) -> desk::Miss {
    use std::io::Error;
    desk::Miss::Refused(Error::from_raw_os_error(code).into())
}

fn law() -> desk::Retry {
    use dope_manifold::desk::Pool as _;
    pools::Users::RETRY
}

fn ends<'a, U: pools::Bytes>(
    t: &'a world::World<'_, '_, U>,
    row: usize,
) -> &'a [io::Cause<io::Step>] {
    &t.lab.work.host.lines[row].book.ends
}

/// a new list of peers keeps the health of those that stay
#[test]
fn aim() {
    world::run::<pools::Users>(1, 1, |t| {
        t.ask(0, 1);
        assert_eq!(t.lab.calm(), timer::Span::NEVER);
        assert_eq!(calls(t), [], "there is nobody to dial");
        let two = desk::Change {
            added: 2,
            ..desk::Change::default()
        };
        assert_eq!(t.aim(0, &[1, 2]), two);
        t.lab.calm();
        assert_eq!(calls(t), [(0, 1)]);
        let same = desk::Change {
            kept: 2,
            ..desk::Change::default()
        };
        assert_eq!(t.aim(0, &[2, 1]), same);
        refuse(t, 0);
        assert_eq!(calls(t), [(0, 2)], "the other peer refused");
        refuse(t, 0);
        t.read(0, Err(no(libc::ECONNREFUSED)), b"");
        assert_eq!(t.aim(0, &[2, 1, 2, 1]), same);
        t.ask(0, 2);
        t.lab.calm();
        assert_eq!(calls(t), [], "both have said no");
        let peers: Vec<_> = (2..19).collect();
        let most = desk::Change {
            added: 15,
            kept: 1,
            retired: 1,
            over: 1,
        };
        assert_eq!(t.aim(0, &peers), most);
        t.lab.calm();
        for port in 3..18 {
            assert_eq!(calls(t), [(0, port)]);
            refuse(t, 0);
        }
        assert_eq!(calls(t), [], "the seventeenth is one too many");
        t.read(0, Err(no(libc::ECONNREFUSED)), b"");
    });
}

/// an idle lane closes at once when its peer is removed
#[test]
fn gone() {
    world::run::<pools::Users>(1, 1, |t| {
        t.aim(0, &[1]);
        t.ask(0, 1);
        t.lab.calm();
        assert_eq!(come(t, 0), "0:1\n");
        t.say(0, &[far::done(0, b"", 1)]);
        t.lab.calm();
        t.ask(1, 2);
        t.aim(0, &[2]);
        t.lab.calm();
        assert_eq!(ends(t, 0), [io::Cause::Spare]);
        t.read(0, Ok(1), b"");
        assert_eq!(calls(t), [(0, 2)]);
        assert_eq!(come(t, 0), "1:2\n");
    });
}

/// a busy lane finishes its orders and takes no more
#[test]
fn works() {
    world::run::<pools::Users>(1, 2, |t| {
        t.aim(0, &[1]);
        t.ask(0, 1);
        t.lab.calm();
        assert_eq!(come(t, 0), "0:1\n");
        t.ask(1, 2);
        t.aim(0, &[2]);
        t.lab.calm();
        assert_eq!(t.got(0), "");
        assert_eq!((ends(t, 0), calls(t)), (&[][..], vec![(1, 2)]));
        t.say(0, &[far::done(0, b"", 1)]);
        t.lab.calm();
        assert_eq!(ends(t, 0), [io::Cause::Spare]);
        t.read(0, Ok(1), b"");
        assert_eq!(calls(t), [(1, 2)]);
        assert_eq!(come(t, 1), "0:2\n");
    });
}

/// a dial to a removed peer is cancelled, and its questions wait for the next one
#[test]
fn cut() {
    for is_there in [false, true] {
        world::run::<pools::Users>(1, 1, |t| {
            t.aim(0, &[1]);
            t.ask(0, 1);
            t.lab.calm();
            assert_eq!(calls(t), [(0, 1)]);
            t.ask(1, 2);
            t.aim(0, &[2]);
            if is_there {
                t.peer(0).done(play::What::Connect);
            }
            t.lab.calm();
            let is_reset = t.lab.net.log().contains(&play::What::Reset);
            assert_ne!(is_reset, is_there, "a connected lane is closed");
            assert_eq!(calls(t), [(0, 2)]);
            assert_eq!(come(t, 0), "0:1\n1:2\n");
            assert_eq!(t.lab.work.host.lines[0].book.peers.len(), 1);
        });
    }
}

/// a void group fails its questions until it has peers again, and rings when a peer fails
#[test]
fn void() {
    world::run::<pools::Users>(1, 1, |t| {
        use crate::world::peer;
        use dope_test::Ear;
        const HINT: u32 = 1000;
        t.ask(0, 1);
        t.ask(1, 2);
        t.lab.calm();
        let own = &mut t.lab.work.host.desk;
        let group = own.group(0).expect("a group");
        group.void(own, desk::Miss::Long);
        t.lab.calm();
        assert_eq!(t.rung(), [0, 1]);
        for who in [0, 1] {
            t.read(who, Err(desk::Miss::Long), b"");
        }
        t.ask(2, 3);
        t.lab.calm();
        t.read(2, Err(desk::Miss::Long), b"");
        assert_eq!(calls(t), []);
        let hint = t.lab.work.bell.wake(HINT);
        group.aim(&mut t.lab.work.host.desk, &[peer(1)], Some(hint));
        t.ask(3, 4);
        t.lab.calm();
        assert_eq!(come(t, 0), "0:4\n");
        t.say(0, &[far::done(0, b"", 4)]);
        t.lab.calm();
        t.read(3, Ok(4), b"");
        reset(t, 0);
        t.ask(4, 5);
        t.lab.calm();
        assert_eq!(calls(t), [(0, 1)]);
        assert!(!Ear(t.lab.work.bell).is_rung(HINT), "it had answered");
        t.peer(0).fail(play::What::Connect, libc::ECONNREFUSED);
        t.lab.pass();
        assert!(Ear(t.lab.work.bell).is_rung(HINT));
        Ear(t.lab.work.bell).hush(HINT);
        t.read(4, Err(no(libc::ECONNREFUSED)), b"");
    });
}

/// a lane that breaks before its first answer counts as a refused dial
#[test]
fn hangup() {
    world::run::<pools::Users>(1, 1, |t| {
        t.aim(0, &[1]);
        t.ask(0, 1);
        t.lab.calm();
        assert_eq!(come(t, 0), "0:1\n");
        reset(t, 0);
        t.read(0, Err(no(libc::ECONNRESET)), b"");
        t.ask(1, 2);
        assert_eq!(wait(t), due(law(), &outage(0, 0, NOW), NOW));
        assert_ne!(t.lab.now, NOW);
    });
}

/// a peer that answers is dialled again at once, however often it breaks
#[test]
fn replica() {
    world::run::<pools::Users>(1, 1, |t| {
        t.aim(0, &[1, 2]);
        t.ask(0, 0);
        t.lab.calm();
        assert_eq!(calls(t), [(0, 1)]);
        assert_eq!(come(t, 0), "0:0\n");
        reset(t, 0);
        t.read(0, Err(no(libc::ECONNRESET)), b"");
        for n in 1..100 {
            t.ask(0, n);
            t.lab.calm();
            assert_eq!(calls(t), [(0, 2)]);
            assert_eq!(come(t, 0), format!("{}:{n}\n", n % 4));
            t.say(0, &[far::done(n % 4, b"", n)]);
            t.lab.calm();
            reset(t, 0);
            t.read(0, Ok(n), b"");
        }
    });
}

/// closing an unused lane is no failure of its peer
#[test]
fn unused() {
    world::run::<pools::Users>(2, 1, |t| {
        for group in [0, 1] {
            t.aim(group, &[group as u16 + 1]);
        }
        for round in 0..4 {
            let group = round % 2;
            let ask = askers::Ask {
                group: Some(group),
                ..askers::Ask::default()
            };
            t.ask(0, ask);
            t.lab.calm();
            assert_eq!(calls(t), [(0, group as u16 + 1)]);
            assert_eq!(ends(t, 0).len(), round);
            t.tell(0, askers::Act::Quit);
            t.lab.calm();
            assert_eq!(come(t, 0), "");
        }
        assert_eq!(ends(t, 0), [io::Cause::Spare; 3]);
    });
}

/// a peer that is down is dialled more and more rarely, and only for a question
#[test]
fn sleeps() {
    world::run::<pools::Users>(1, 1, |t| {
        t.aim(0, &[1]);
        assert_eq!(t.lab.calm(), timer::Span::NEVER);
        t.ask(0, 0);
        assert_eq!(wait(t), NOW);
        refuse(t, 0);
        t.read(0, Err(no(libc::ECONNREFUSED)), b"");
        // the time limit of the refused connect
        assert_eq!(t.lab.calm(), timer::Span::ms(5000));
        let away = outage(0, 0, NOW);
        let mut begun = NOW;
        for n in 1..20 {
            t.ask(0, n);
            let next = due(law(), &away, begun);
            assert_eq!(wait(t), next, "round {n}");
            begun = next;
            refuse(t, 0);
            t.read(0, Err(no(libc::ECONNREFUSED)), b"");
        }
        assert!(begun > dope_test::Clock::tick(20_000), "the pauses grow");
        t.lab.now = dope_test::Clock::end(begun, timer::Span::ms(5000));
        assert_eq!(t.lab.calm(), timer::Span::NEVER);
        assert_eq!(calls(t), [], "nobody asks");
    });
}

/// a peer that keeps breaking has growing pauses, until one lane lasts
#[test]
fn flap() {
    world::run::<pools::Users>(1, 1, |t| {
        t.aim(0, &[1]);
        t.ask(0, 0);
        t.lab.calm();
        refuse(t, 0);
        t.read(0, Err(no(libc::ECONNREFUSED)), b"");
        let away = outage(0, 0, NOW);
        let mut begun = NOW;
        for n in 1..=10 {
            t.ask(0, n);
            let next = due(law(), &away, begun).max(t.lab.now);
            assert_eq!(wait(t), next, "round {n}");
            begun = next;
            let number = (n - 1) % 4;
            assert_eq!(come(t, 0), format!("{number}:{n}\n"));
            t.say(0, &[far::done(number, b"", n)]);
            t.lab.calm();
            t.read(0, Ok(n), b"");
            let life = if n == 10 { 5000 } else { 1000 };
            t.lab.now = dope_test::Clock::end(begun, timer::Span::ms(life));
            reset(t, 0);
        }
        assert!(due(law(), &away, begun) > dope_test::Clock::end(begun, timer::Span::ms(1000)));
        for n in 11..13 {
            t.ask(0, n);
            t.lab.calm();
            assert_eq!(calls(t), [(0, 1)], "all is forgotten");
            let number = (n - 1) % 4;
            assert_eq!(come(t, 0), format!("{number}:{n}\n"));
            t.say(0, &[far::done(number, b"", n)]);
            t.lab.calm();
            reset(t, 0);
            t.read(0, Ok(n), b"");
        }
    });
}

/// the first answer ends the pause and allows more lanes
#[test]
fn more() {
    world::run::<pools::Users>(1, 2, |t| {
        use crate::far::part;
        t.aim(0, &[1]);
        t.ask(0, 0);
        t.lab.calm();
        refuse(t, 0);
        t.read(0, Err(no(libc::ECONNREFUSED)), b"");
        for who in 0..5 {
            t.ask(who, 1);
        }
        wait(t);
        assert_eq!(calls(t), [(0, 1)], "one try, though five wait");
        assert_eq!(come(t, 0), "0:1\n1:1\n2:1\n3:1\n");
        assert_eq!(calls(t), [], "it has not answered yet");
        t.say(0, &[part(0, b"x")]);
        t.lab.calm();
        assert_eq!(calls(t), [(1, 1)]);
    });
}

/// an idle lane is given to a group without one, after its own questions
#[test]
fn spare() {
    world::run::<pools::Users>(2, 1, |t| {
        t.aim(0, &[1]);
        t.aim(1, &[2]);
        for who in 0..5 {
            t.ask(who, who as u8);
        }
        t.lab.calm();
        assert_eq!(come(t, 0), "0:0\n1:1\n2:2\n3:3\n");
        let other = askers::Ask {
            query: 9,
            group: Some(1),
            ..askers::Ask::default()
        };
        t.ask(9, other);
        t.lab.calm();
        let all = [0, 1, 2, 3].map(|number| far::done(number, b"", number));
        t.say(0, &all);
        t.lab.calm();
        assert_eq!((ends(t, 0), calls(t)), (&[][..], vec![]));
        assert_eq!(t.got(0), "0:4\n", "its own come first");
        t.say(0, &[far::done(0, b"", 4)]);
        t.lab.calm();
        assert_eq!(ends(t, 0), [io::Cause::Spare]);
        assert_eq!(calls(t), [(0, 2)]);
        for who in 0..5 {
            t.read(who, Ok(who as u8), b"");
        }
        assert_eq!(come(t, 0), "1:9\n");
    });
}

/// a kept lane is never given to another group, even when idle
#[test]
fn held() {
    world::run::<pools::Users>(2, 1, |t| {
        keep::keep(t);
        t.aim(1, &[2]);
        let other = askers::Ask {
            group: Some(1),
            ..askers::Ask::from(2)
        };
        t.ask(1, other);
        t.lab.calm();
        assert_eq!((ends(t, 0), calls(t)), (&[][..], vec![]));
    });
}

/// a group whose lane is kept gets the idle lane of another group
#[test]
fn kept() {
    world::run::<pools::Users>(2, 2, |t| {
        keep::keep(t);
        t.aim(1, &[2]);
        let other = askers::Ask {
            group: Some(1),
            ..askers::Ask::from(2)
        };
        t.ask(1, other);
        t.lab.calm();
        assert_eq!(calls(t), [(1, 2)]);
        assert_eq!(come(t, 1), "0:2\n");
        t.say(1, &[far::done(0, b"", 2)]);
        t.lab.calm();
        t.read(1, Ok(2), b"");
        assert_eq!(ends(t, 1), [], "nobody needs it yet");
        t.ask(2, 3);
        t.lab.calm();
        assert_eq!(ends(t, 0), []);
        assert_eq!(ends(t, 1), [io::Cause::Spare]);
        assert_eq!(calls(t), [(1, 1)]);
        assert_eq!(come(t, 1), "1:3\n");
    });
}

/// warm lanes are dialled without a question, one at a time while the peer is down
#[test]
fn warm() {
    use crate::pools::Posts;
    world::run::<Posts>(2, 3, |t| {
        use dope_manifold::desk::Pool as _;
        t.aim(0, &[1]);
        t.lab.calm();
        assert_eq!(calls(t), [(0, 1), (1, 1), (2, 1)]);
        for row in 0..3 {
            assert_eq!(come(t, row), "");
        }
        reset(t, 0);
        reset(t, 1);
        let next = due(Posts::RETRY, &outage(0, 0, NOW), NOW);
        assert_eq!(wait(t), next);
        assert_eq!(calls(t).len(), 1, "the other row stays free");
        assert_eq!(calls(t)[0].1, 1);
        t.aim(1, &[2]);
        t.lab.calm();
        let mut ports: Vec<_> = calls(t).into_iter().map(|call| call.1).collect();
        ports.sort_unstable();
        assert_eq!(ports, [1, 2]);
    });
}

/// two groups that lack lanes take turns at the free rows
#[test]
fn turns() {
    world::run::<pools::Users>(2, 5, |t| {
        t.aim(0, &[1]);
        t.aim(1, &[2]);
        for who in 0..9 {
            t.ask(who, 1);
        }
        let other = askers::Ask {
            group: Some(1),
            ..askers::Ask::from(2)
        };
        t.ask(9, other);
        t.lab.calm();
        assert_eq!(calls(t), [(0, 1), (1, 2), (2, 1), (3, 1)]);
    });
}

/// all lanes go to one peer: the next is asked when nobody is left at it, and who is found stays
#[test]
fn first() {
    let to = |t: &world::World<'_, '_, pools::Users>| {
        let ports = calls(t).into_iter().map(|call| call.1);
        ports.collect::<Vec<_>>()
    };
    world::run::<pools::Users>(1, 3, |t| {
        t.aim(0, &[1, 2, 3]);
        for who in 0..9 {
            t.ask(who, 1);
        }
        t.lab.calm();
        assert_eq!(to(t), [1, 1, 1]);
        refuse(t, 1);
        refuse(t, 0);
        assert_eq!(calls(t), [(2, 1)], "it may still say yes");
        refuse(t, 2);
        assert_eq!(to(t), [2, 2, 2], "at once");
        t.up(0);
        refuse(t, 1);
        refuse(t, 2);
        assert_eq!(to(t), [], "one is there");
        let turned = desk::Change {
            kept: 3,
            ..desk::Change::default()
        };
        assert_eq!(t.aim(0, &[3, 1, 2]), turned);
        assert_ne!(wait(t), NOW);
        assert_eq!(to(t), [2], "and it stays, in whatever order they come");
        t.aim(0, &[3, 1]);
        t.lab.calm();
        assert_eq!(to(t), [3, 3], "until it is taken from the list");
    });
}

/// a peer that says nothing is left soon for another one, and not so soon where there is none
#[test]
fn silent() {
    world::run::<pools::Users>(1, 2, |t| {
        let soon = timer::Span::ms(2_000);
        t.aim(0, &[1, 2]);
        t.ask(0, 1);
        assert_eq!(t.lab.calm(), soon);
        assert_eq!(calls(t), [(0, 1)]);
        t.lab.now = dope_test::Clock::end(NOW, soon);
        t.lab.calm();
        assert_eq!(calls(t), [(1, 2)]);
        t.up(1);
        for who in 1..6 {
            t.ask(who, 1);
        }
        t.lab.calm();
        assert_eq!(calls(t), [(0, 2)]);
        t.lab.now = dope_test::Clock::end(t.lab.now, soon);
        t.lab.calm();
        assert_eq!(calls(t), [(0, 2)], "there is nobody else to ask");
    });
}

/// only groups with questions are dialled, in the order of the questions
#[test]
fn many() {
    world::run::<pools::Users>(200, 4, |t| {
        for group in 0..200 {
            t.aim(group, &[group as u16 + 1]);
        }
        for (who, group) in [172, 4, 97].into_iter().enumerate() {
            let ask = askers::Ask {
                group: Some(group),
                ..askers::Ask::default()
            };
            t.ask(who as u32, ask);
        }
        t.lab.calm();
        assert_eq!(calls(t), [(0, 173), (1, 5), (2, 98)]);
    });
}

/// the pause after a refusal does not depend on the uptime
#[test]
fn ages() {
    for ms in dope_test::Clock::AGES {
        world::run::<pools::Users>(1, 1, |t| {
            let now = dope_test::Clock::up(ms);
            t.lab.now = now;
            t.aim(0, &[1]);
            t.ask(0, 1);
            t.lab.calm();
            assert_eq!(calls(t), [(0, 1)], "at once");
            refuse(t, 0);
            t.read(0, Err(no(libc::ECONNREFUSED)), b"");
            t.ask(0, 2);
            let pause = wait(t).since(now);
            assert!((100..=201).contains(&pause.get()), "{ms}: {pause:?}");
        });
    }
}

/// a pause ends, even after a year
#[test]
fn month() {
    for days in [1, 24, 25, 30, 49, 50, 400] {
        world::run::<pools::Users>(1, 1, |t| {
            t.aim(0, &[1]);
            t.ask(0, 1);
            t.lab.calm();
            refuse(t, 0);
            t.read(0, Err(no(libc::ECONNREFUSED)), b"");
            t.lab.now = dope_test::Clock::tick(days * 86_400_000);
            t.ask(0, 2);
            t.lab.calm();
            assert_eq!(calls(t), [(0, 1)], "day {days}");
        });
    }
}

/// a kept lane outlives its removed peer, serves only its keeper and closes with it
#[test]
fn moved() {
    world::run::<pools::Users>(1, 2, |t| {
        keep::keep(t);
        assert_eq!(t.aim(0, &[2]).retired, 1);
        t.lab.calm();
        assert_eq!((ends(t, 0), calls(t)), (&[][..], vec![]));
        t.ask(1, 3);
        t.lab.calm();
        assert_eq!(calls(t), [(1, 2)]);
        t.ask(0, 2);
        t.lab.calm();
        assert_eq!(t.got(0), "1:2\n");
        t.say(0, &[far::done(1, b"", 2)]);
        t.lab.calm();
        t.read(0, Ok(2), b"");
        assert_eq!(ends(t, 0), [], "it is kept");
        t.tell(0, askers::Act::Quit);
        t.lab.calm();
        assert_eq!(ends(t, 0), [io::Cause::Spare]);
        assert_eq!(come(t, 1), "0:3\n");
        t.say(1, &[far::done(0, b"", 3)]);
        t.lab.calm();
        t.read(1, Ok(3), b"");
    });
}

/// its keeper leaves with an open question: the lane closes after the answer
#[test]
fn orphan() {
    world::run::<pools::Users>(1, 2, |t| {
        keep::keep(t);
        t.aim(0, &[2]);
        t.ask(0, 2);
        t.lab.calm();
        assert_eq!(t.got(0), "1:2\n");
        t.tell(0, askers::Act::Quit);
        t.lab.calm();
        assert_eq!(ends(t, 0), []);
        t.say(0, &[far::done(1, b"", 2)]);
        t.lab.calm();
        assert_eq!(ends(t, 0), [io::Cause::Spare]);
    });
}

/// an outage is logged once, and once when it is over
#[test]
fn told() {
    world::run::<pools::Users>(1, 1, |t| {
        dope_test::Told::said();
        t.aim(0, &[1]);
        t.ask(0, 1);
        t.lab.calm();
        refuse(t, 0);
        t.read(0, Err(no(libc::ECONNREFUSED)), b"");
        let said = dope_test::Told::said();
        t.ask(0, 2);
        let ms = wait(t).since(NOW).get();
        let text = "warn 127.0.0.1:1: Connection refused (os error 111)";
        assert_eq!(said, [format!("{text}, trying again in {ms} ms")]);
        for n in 3..5 {
            refuse(t, 0);
            t.read(0, Err(no(libc::ECONNREFUSED)), b"");
            t.ask(0, n);
            wait(t);
        }
        t.ask(1, 5);
        t.lab.calm();
        assert_eq!(come(t, 0), "0:4\n1:5\n");
        assert_eq!(
            dope_test::Told::said(),
            [""; 0],
            "the same outage, and no answer yet"
        );
        t.say(0, &[far::done(0, b"", 1), far::done(1, b"", 1)]);
        t.lab.calm();
        assert_eq!(dope_test::Told::said(), ["info 127.0.0.1:1 answers again"]);
        for who in [0, 1] {
            t.read(who, Ok(1), b"");
        }
        reset(t, 0);
        assert_eq!(dope_test::Told::said(), [""; 0], "a lane at rest may end");
    });
}

/// a lane lost with open questions is a warning, a protocol error is an error
#[test]
fn denied() {
    world::run::<pools::Users>(1, 1, |t| {
        dope_test::Told::said();
        t.aim(0, &[1]);
        t.ask(0, 1);
        t.ask(1, 2);
        t.lab.calm();
        assert_eq!(come(t, 0), "0:1\n1:2\n");
        t.say(0, &[far::done(0, b"", 1)]);
        t.lab.calm();
        t.read(0, Ok(1), b"");
        end(t, 0);
        let one = "warn 127.0.0.1:1: the connection was lost, 1 question was open";
        assert_eq!(dope_test::Told::said(), [one]);
        t.read(1, Err(desk::Miss::Lost), b"");
        t.ask(2, 3);
        t.lab.calm();
        assert_eq!(come(t, 0), "2:3\n");
        t.say(0, &[far::bad()]);
        t.lab.calm();
        let said = dope_test::Told::said().concat();
        let text = "error 127.0.0.1:1: an answer was longer than it may be, trying again in ";
        assert!(said.starts_with(text), "{said}");
    });
}

/// four questions on one lane
fn four(t: &mut world::World<'_, '_, pools::Users>) {
    dope_test::Told::said();
    t.aim(0, &[1]);
    for who in 0..4 {
        t.ask(who, who as u8);
    }
    t.lab.calm();
    assert_eq!(come(t, 0), "0:0\n1:1\n2:2\n3:3\n");
}

/// some askers leave before their answers
fn leave(t: &mut world::World<'_, '_, pools::Users>, some: ops::Range<u32>) {
    for who in some {
        t.tell(who, askers::Act::End);
    }
    t.lab.calm();
}

/// one more question: who is dialled for it at once
fn next(t: &mut world::World<'_, '_, pools::Users>) -> Vec<(u32, u16)> {
    t.ask(9, 9);
    t.lab.calm();
    calls(t)
}

/// a lane that has answered may end or break unnoticed when nobody waits
#[test]
fn rested() {
    world::run::<pools::Users>(1, 1, |t| {
        four(t);
        t.say(0, &[far::done(0, b"", 0)]);
        leave(t, 1..4);
        end(t, 0);
        assert_eq!(dope_test::Told::said(), [""; 0]);
        assert_eq!(next(t), [(0, 1)]);
        t.up(0);
        leave(t, 9..10);
        reset(t, 0);
        assert_eq!(dope_test::Told::said(), [""; 0]);
        assert_eq!(next(t), [(0, 1)]);
    });
}

/// a lane that ends with an open question is logged, its peer stays healthy
#[test]
fn open() {
    world::run::<pools::Users>(1, 1, |t| {
        four(t);
        t.say(0, &[far::done(0, b"", 0)]);
        leave(t, 1..3);
        end(t, 0);
        let one = "warn 127.0.0.1:1: the connection was lost, 1 question was open";
        assert_eq!(dope_test::Told::said(), [one]);
        t.read(3, Err(desk::Miss::Lost), b"");
        assert_eq!(next(t), [(0, 1)]);
    });
}

/// a lane that ends after all askers have left is no failure, even without an answer
#[test]
fn ours() {
    world::run::<pools::Users>(1, 1, |t| {
        use crate::far::bye;
        four(t);
        leave(t, 0..4);
        end(t, 0);
        assert_eq!(dope_test::Told::said(), [""; 0]);
        assert_eq!(next(t), [(0, 1)]);
        come(t, 0);
        leave(t, 9..10);
        t.say(0, &[bye()]);
        t.lab.calm();
        assert_eq!(ends(t, 0), [io::Cause::Peer, io::Cause::Done]);
        assert_eq!(dope_test::Told::said(), [""; 0]);
        assert_eq!(next(t), [(0, 1)]);
    });
}

/// a lane that is reset before its first answer is one, though all askers have left
#[test]
fn broke() {
    world::run::<pools::Users>(1, 1, |t| {
        four(t);
        leave(t, 0..4);
        reset(t, 0);
        let said = dope_test::Told::said().concat();
        let text = "warn 127.0.0.1:1: Connection reset by peer (os error 104), trying again in ";
        assert!(said.starts_with(text), "{said}");
        assert_eq!(next(t), []);
    });
}

/// so is one that ends with an open question before its first answer
#[test]
fn mute() {
    world::run::<pools::Users>(1, 1, |t| {
        four(t);
        leave(t, 0..3);
        end(t, 0);
        let said = dope_test::Told::said().concat();
        let text = "warn 127.0.0.1:1: the connection was lost, trying again in ";
        assert!(said.starts_with(text), "{said}");
        t.read(3, Err(desk::Miss::Lost), b"");
        assert_eq!(next(t), []);
    });
}

/// each peer is tried once, even if each takes a minute to refuse
#[test]
fn slow() {
    world::run::<pools::Users>(1, 1, |t| {
        t.lab.work.host.law.is_shy = true;
        let mut minutes = (1..).map(|n| dope_test::Clock::tick(60_000 * n));
        for ports in [&[1, 2][..], &[1], &[2]] {
            t.aim(0, &[1, 2]);
            t.ask(0, 1);
            t.lab.calm();
            for &port in ports {
                assert_eq!(t.rung(), [], "the other one may still say yes");
                assert_eq!(calls(t), [(0, port)]);
                assert_eq!(come(t, 0), "", "it has not greeted");
                t.lab.now = minutes.next().expect("a minute");
                t.say(0, &[far::bad()]);
                t.lab.calm();
            }
            assert_eq!(t.rung(), [0], "at once");
            assert_eq!(calls(t), []);
            t.read(0, Err(desk::Miss::Long), b"");
        }
    });
}
