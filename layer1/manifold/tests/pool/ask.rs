use crate::{askers, far, pools, world};
use dope::{timer, wake};
use dope_manifold::{chore, desk};
use dope_test::{alloc, play};
use std::{cell, convert, ops};

/// an answer may arrive in two pieces, cut anywhere
#[test]
fn cut() {
    world::run::<pools::Users>(1, 1, |t| {
        t.stand(1);
        let bytes = b"abcdefghijklmnopqrstuvwxyz0123456789XYZ!";
        for (cut, number) in (0..=bytes.len()).zip((0..4).cycle()) {
            t.ask(0, b'q');
            t.pass();
            assert_eq!(t.got(0), format!("{number}:113\n"));
            if cut > 0 {
                t.say(0, &[far::part(number, &bytes[..cut])]);
                t.pass();
                assert_eq!(t.rung(), [0]);
                assert_eq!(t.look(0), askers::Seen::Busy);
                assert_eq!(t.peer(0).room(), 256, "the page went home");
            }
            t.tell(0, askers::Act::Take(24));
            t.say(0, &[far::done(number, &bytes[cut..], 1)]);
            t.pass();
            assert_eq!(t.rung(), [0]);
            assert_eq!(t.note(0).heard(), bytes[..24]);
            assert_eq!(t.peer(0).room(), 256, "before all of it is read");
            assert_eq!(t.take(0, 10), bytes[24..34]);
            t.read(0, Ok(1), &bytes[34..]);
        }
    });
}

/// two answers for one asker in one landing: one bell, and each has its own piece
#[test]
fn twin() {
    world::run::<pools::Users>(1, 1, |t| {
        t.stand(1);
        for (hand, query) in [(0, 0), (1, 1)] {
            t.ask((0, hand), query);
        }
        t.pass();
        assert_eq!(t.got(0), "0:0\n1:1\n");
        for hand in [0, 1] {
            t.tell((0, hand), askers::Act::Look);
            t.tell((0, hand), askers::Act::Take(4));
        }
        t.say(0, &[far::done(0, b"a", 3), far::done(1, b"bcd", 4)]);
        t.pass();
        assert_eq!(t.rung(), [0]);
        assert_eq!(t.note((0, 0)).seen, Some(askers::Seen::Done(Ok(3))));
        assert_eq!(t.note((0, 1)).seen, Some(askers::Seen::Done(Ok(4))));
        assert_eq!(
            (t.note((0, 0)).heard(), t.note((0, 1)).heard()),
            (b"a".into(), b"bcd".into())
        );
    });
}

/// one asker, two lanes: one bell for each answer, or one if both arrive together
#[test]
fn pair() {
    world::run::<pools::Users>(2, 2, |t| {
        t.stand(2);
        for first in 0..3 {
            for hand in 0..2 {
                use crate::askers::Ask;
                let group = Some(hand);
                let query = 1 + hand as u8;
                let ask = Ask {
                    query,
                    group,
                    ..Default::default()
                };
                t.ask((0, hand), ask);
            }
            t.pass();
            let number = first as u8;
            assert_eq!(t.got(0), format!("{number}:1\n"));
            assert_eq!(t.got(1), format!("{number}:2\n"));
            let answers = [far::done(number, b"ab", 1), far::done(number, b"cd", 2)];
            let (now, late): (Vec<_>, Vec<_>) =
                (0..2).partition(|&hand| first == 2 || first == hand);
            for lanes in [now, late] {
                for &lane in &lanes {
                    t.say(lane as u32, &answers[lane..=lane]);
                }
                t.pass();
                assert_eq!(t.rung(), if lanes.is_empty() { &[][..] } else { &[0] });
                for hand in lanes {
                    let said = askers::Seen::Done(Ok(1 + hand as u8));
                    assert_eq!(t.look((0, hand)), said);
                }
            }
            t.read((0, 0), Ok(1), b"ab");
            t.read((0, 1), Ok(2), b"cd");
        }
    });
}

/// reads and asks again in one turn: the page is returned and the question sent at once
#[test]
fn chain() {
    world::run::<pools::Users>(1, 1, |t| {
        t.stand(1);
        t.ask(1, 1);
        t.pass();
        assert_eq!(t.got(0), "0:1\n");
        for act in [
            askers::Act::Take(5),
            askers::Act::End,
            askers::Act::Reply,
            askers::Act::Ask(9.into()),
        ] {
            t.tell(1, act);
        }
        t.say(0, &[far::done(0, b"first", 9)]);
        t.pass();
        assert_eq!(t.note(1).heard(), b"first");
        assert_eq!(t.note(1).reply, Some(9));
        assert!(t.peer(0).is_flying(play::What::Recv));
        assert_eq!(t.got(0), "1:9\n");
    });
}

/// bytes left unread are kept in front of later ones, beside a second answer
#[test]
fn both() {
    world::run::<pools::Users>(1, 1, |t| {
        t.stand(1);
        t.ask((0, 0), 1);
        t.ask((0, 1), 2);
        t.pass();
        assert_eq!(t.got(0), "0:1\n1:2\n");
        t.tell((0, 0), askers::Act::Take(2));
        t.say(0, &[far::part(0, b"123456")]);
        t.pass();
        assert_eq!(t.note((0, 0)).heard(), b"12");
        t.say(0, &[far::done(0, b"78", 1), far::done(1, b"90", 2)]);
        t.pass();
        assert!(t.peer(0).is_flying(play::What::Recv), "the page went home");
        let turns = t.lab.work.host.lines[0].book.turns;
        t.read((0, 0), Ok(1), b"345678");
        t.read((0, 1), Ok(2), b"90");
        assert_eq!(t.lab.work.host.lines[0].book.turns, turns);
    });
}

/// a slow reader blocks neither the others nor the lane
#[test]
fn slow() {
    world::run::<pools::Users>(1, 1, |t| {
        t.stand(1);
        for id in 0..3 {
            t.ask(id, id as u8);
        }
        t.pass();
        assert_eq!(t.got(0), "0:0\n1:1\n2:2\n");
        t.tell(1, askers::Act::Take(9));
        t.tell(2, askers::Act::Take(9));
        let answers = [(0, b"a"), (1, b"b"), (2, b"c")];
        t.say(0, &answers.map(|(id, bytes)| far::done(id, bytes, id)));
        t.pass();
        assert_eq!(t.rung(), [0, 1, 2]);
        assert_eq!(
            (t.note(1).heard(), t.note(2).heard()),
            (b"b".into(), b"c".into())
        );
        assert!(t.peer(0).is_flying(play::What::Recv));
        t.read(0, Ok(0), b"a");
    });
}

/// what the reader reports
#[derive(Default)]
struct Said {
    at: cell::Cell<Option<wake::At>>,
    /// since the end of the turn in which it read
    span: cell::Cell<Option<alloc::Span>>,
}

/// asks once, reads the answer, then asks again or frees its place
struct Reader<'t> {
    is_last: bool,
    said: &'t Said,
}

impl<'d> chore::Chore<'d> for Reader<'_> {
    type Host = world::Host<'d, pools::Users>;
    type Work = desk::Wait<'d, pools::Users>;
    type Out = convert::Infallible;

    fn turn(
        &mut self,
        wait: &mut Self::Work,
        host: &mut Self::Host,
        _: timer::Tick,
        wake: wake::Wake<'d>,
    ) -> ops::ControlFlow<Self::Out, timer::Due> {
        use dope_manifold::desk::Look;
        self.said.at.set(Some(wake.at));
        match wait.look(&host.desk) {
            Look::Idle(idle) => idle.ask(&mut host.desk, wake, 1),
            Look::Busy(_) => {}
            Look::Done(_, mut busy) => {
                assert_eq!(busy.take(usize::MAX), b"ada lovelace");
                busy.end();
                let Look::Idle(idle) = wait.look(&host.desk) else {
                    panic!("it has ended")
                };
                let span = alloc::Span::begin();
                if self.is_last {
                    idle.free(&mut host.desk);
                } else {
                    idle.ask(&mut host.desk, wake, 2);
                }
                assert_eq!(span.finish().frees, 0);
                self.said.span.set(Some(alloc::Span::begin()));
            }
        }
        ops::ControlFlow::Continue(timer::Due::NONE)
    }
}

/// copied bytes stay in place until the turn ends, and are freed then
#[test]
fn still() {
    for is_last in [false, true] {
        world::run::<pools::Users>(1, 1, |t| {
            use dope_manifold::chore::{Chores, Front as _};
            t.stand(1);
            let said = &Said::default();
            let mut front = Chores::new(Reader { is_last, said }, &mut t.lab.work.host);
            t.lab.step(&mut front);
            assert_eq!(t.got(0), "0:1\n");
            t.say(0, &[far::part(0, b"ada")]);
            t.lab.step(&mut front);
            t.say(0, &[far::done(0, b" lovelace", 1)]);
            t.pass();
            let (now, work) = (t.lab.now, &mut t.lab.work);
            let at = said.at.get().expect("a turn");
            let turn = front.run(now, &mut work.host, work.bell, at);
            assert!(turn.is_continue());
            let span = said.span.take().expect("an answer");
            assert_eq!(span.finish().frees, 1);
        });
    }
}

/// a desk without a group fails every question
#[test]
fn nobody() {
    world::run::<pools::Users>(0, 1, |t| {
        for query in 1..3 {
            use dope_manifold::desk::Miss;
            t.ask(0, query);
            t.lab.calm();
            t.read(0, Err(Miss::Lost), b"");
        }
        assert_eq!(t.look(0), askers::Seen::Idle(None));
    });
}
