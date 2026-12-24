use crate::{askers, dial, far, pools, tag, world};
use dope_manifold::desk;

type World<'r, 'd> = world::World<'r, 'd, pools::Users>;

/// the reason of the first asker
const WHY: u8 = 7;

/// a question on the lane kept by hand 0
fn on(query: u8) -> askers::Ask {
    askers::Ask {
        on: Some(0),
        ..askers::Ask::from(query)
    }
}

/// asker 0 keeps the lane of row 0, and all is idle
pub(super) fn keep(t: &mut World<'_, '_>) {
    t.aim(0, &[1]);
    let ask = askers::Ask {
        keep: Some(WHY),
        ..askers::Ask::from(1)
    };
    t.ask(0, ask);
    t.lab.calm();
    assert_eq!(dial::come(t, 0), "0:1\n");
    t.say(0, &[far::done(0, b"", 1)]);
    t.lab.calm();
    t.read(0, Ok(1), b"");
    assert_eq!(t.look(0), askers::Seen::Idle(Some(WHY)));
}

/// a kept lane serves its keeper alone, whatever group it names
#[test]
fn kept() {
    world::run::<pools::Users>(2, 2, |t| {
        assert!(t.lab.work.host.desk.group(2).is_none());
        keep(t);
        for who in 1..4 {
            t.ask(who, who as u8);
        }
        let other = askers::Ask {
            group: Some(1),
            keep: Some(8),
            ..askers::Ask::from(4)
        };
        t.ask(0, other);
        t.lab.calm();
        assert_eq!(t.got(0), "1:4\n");
        assert_eq!(dial::calls(t), [(1, 1)]);
        assert_eq!(dial::come(t, 1), "0:1\n1:2\n2:3\n");
        t.say(0, &[far::done(1, b"x", 4)]);
        t.lab.calm();
        t.read(0, Ok(4), b"x");
        assert_eq!(t.look(0), askers::Seen::Idle(Some(WHY)));
    });
}

/// a retry is possible on the kept lane, but not after it broke
#[test]
fn back() {
    world::run::<pools::Users>(1, 1, |t| {
        use crate::far::again;
        keep(t);
        t.ask(0, 2);
        t.lab.calm();
        assert_eq!(t.got(0), "1:2\n");
        t.say(0, &[again(1)]);
        t.lab.calm();
        assert_eq!(t.look(0), askers::Seen::Done(Err(desk::Miss::Lost)));
        assert!(t.note(0).state.is_again);
        t.tell(0, askers::Act::End);
        t.say(0, &[far::bad()]);
        t.lab.calm();
        assert_eq!(t.look(0), askers::Seen::Done(Err(desk::Miss::Long)));
        assert!(!t.note(0).state.is_again);
    });
}

/// several questions at once go out on the kept lane, in order
#[test]
fn tx() {
    world::run::<pools::Users>(1, 1, |t| {
        keep(t);
        for hand in 1..4 {
            t.ask((0, hand), on(10 + hand as u8));
        }
        t.ask(0, 10);
        t.lab.calm();
        assert_eq!(t.got(0), "1:11\n2:12\n3:13\n0:10\n");
        let answers = [(1, b"a"), (2, b"b"), (3, b"c"), (0, b"d")];
        let words = answers.map(|(number, bytes)| far::done(number, bytes, number));
        t.say(0, &words);
        t.lab.calm();
        for (number, bytes) in answers {
            t.read((0, number.into()), Ok(number), bytes);
        }
        let none = askers::Ask {
            on: Some(2),
            ..askers::Ask::from(5)
        };
        t.ask((0, 1), none);
        t.lab.calm();
        t.read((0, 1), Err(desk::Miss::Lost), b"");
        assert_eq!((t.got(0), dial::calls(t)), (String::new(), vec![]));
    });
}

/// the keeper has left: two others wait until the lane is reset
fn given(t: &mut World<'_, '_>) {
    use crate::far::hello;
    for who in [3, 4] {
        t.ask(who, who as u8);
    }
    t.lab.calm();
    assert_eq!(t.lab.work.host.lines[0].book.resets, [WHY]);
    assert_eq!(t.got(0), "");
    t.say(0, &[hello()]);
    t.lab.calm();
    let orders = tag::orders(&t.got(0));
    assert_eq!(orders.len(), 2);
    assert!(orders.iter().map(|order| order.1).eq([3, 4]));
    assert_eq!(t.lab.work.host.lines[0].book.resets, [WHY]);
}

/// gives an idle lane back
#[test]
fn free() {
    world::run::<pools::Users>(1, 1, |t| {
        t.lab.work.host.law.is_lazy = true;
        keep(t);
        t.tell(0, askers::Act::Free);
        given(t);
        assert_eq!(t.look(0), askers::Seen::Idle(None));
    });
}

/// leaves while its question waits: it is never sent
#[test]
fn quit() {
    world::run::<pools::Users>(1, 1, |t| {
        t.lab.work.host.law.is_lazy = true;
        keep(t);
        t.ask(0, 2);
        t.tell(0, askers::Act::Quit);
        given(t);
    });
}

/// leaves while its question runs: the lane hears it, nobody gets the answer
#[test]
fn gone() {
    world::run::<pools::Users>(1, 1, |t| {
        t.lab.work.host.law.is_lazy = true;
        keep(t);
        t.ask(0, 2);
        t.lab.calm();
        assert_eq!(t.got(0), "1:2\n");
        t.rung();
        t.tell(0, askers::Act::Quit);
        t.lab.calm();
        assert_eq!(t.lab.work.host.lines[0].book.gone, [1]);
        t.say(0, &[far::done(1, b"x", 2)]);
        t.lab.calm();
        assert_eq!(t.rung(), []);
        given(t);
    });
}

/// gives the lane back while another question waits for it: that one fails
#[test]
fn left() {
    world::run::<pools::Users>(1, 1, |t| {
        t.lab.work.host.law.is_lazy = true;
        keep(t);
        t.ask((0, 1), on(5));
        t.tell(0, askers::Act::Free);
        t.lab.calm();
        t.read((0, 1), Err(desk::Miss::Lost), b"");
        given(t);
    });
}

/// keeps the lane and asks three questions on it
fn three(t: &mut World<'_, '_>) {
    keep(t);
    for hand in 1..4 {
        t.ask((0, hand), on(hand as u8));
    }
}

/// the questions run, and one more waits
fn load(t: &mut World<'_, '_>) {
    use crate::far::late;
    t.lab.calm();
    t.got(0);
    t.say(0, &[late()]);
    t.ask((0, 4), on(4));
    t.lab.calm();
    assert_eq!(t.got(0), "");
}

/// one answer, then the lane breaks: the others fail
fn lose(t: &mut World<'_, '_>) {
    t.say(0, &[far::done(1, b"x", 1)]);
    t.lab.calm();
    t.say(0, &[far::bad()]);
    t.lab.calm();
    t.read((0, 1), Ok(1), b"x");
    for hand in 2..5 {
        t.read((0, hand), Err(desk::Miss::Long), b"");
    }
}

/// the keeper gets the error once and keeps nothing
fn told(t: &mut World<'_, '_>) {
    t.read(0, Err(desk::Miss::Long), b"");
    assert_eq!(t.look(0), askers::Seen::Idle(None));
    t.lab.calm();
    assert_eq!(dial::calls(t), [], "nobody asks");
}

/// the peer closes an idle kept lane: the keeper gets the error at once
#[test]
fn hung() {
    world::run::<pools::Users>(1, 1, |t| {
        keep(t);
        t.say(0, &[]);
        t.lab.calm();
        t.read(0, Err(desk::Miss::Lost), b"");
        assert_eq!(t.look(0), askers::Seen::Idle(None));
    });
}

/// breaks while hand 0 is idle
#[test]
fn idle() {
    world::run::<pools::Users>(1, 1, |t| {
        three(t);
        load(t);
        lose(t);
        told(t);
    });
}

/// breaks while the question of hand 0 waits
#[test]
fn waits() {
    world::run::<pools::Users>(1, 1, |t| {
        three(t);
        load(t);
        t.ask(0, 9);
        t.lab.calm();
        assert_eq!(t.got(0), "");
        lose(t);
        told(t);
    });
}

/// breaks while the question of hand 0 runs
#[test]
fn runs() {
    world::run::<pools::Users>(1, 1, |t| {
        three(t);
        t.ask(0, 9);
        load(t);
        lose(t);
        told(t);
    });
}

/// breaks with an unread answer for hand 0, which is read first
#[test]
fn unread() {
    world::run::<pools::Users>(1, 1, |t| {
        three(t);
        t.ask(0, 9);
        load(t);
        t.say(0, &[far::done(0, b"y", 9)]);
        t.lab.calm();
        lose(t);
        t.read(0, Ok(9), b"y");
        told(t);
    });
}

/// an answer that lands as the lane breaks is still read
#[test]
fn last() {
    world::run::<pools::Users>(1, 1, |t| {
        use crate::dial::no;
        use dope_test::play::What;
        use libc::EPIPE;
        keep(t);
        t.ask((0, 1), on(2));
        t.lab.calm();
        t.say(0, &[far::done(1, b"x", 2)]);
        t.peer(0).fail(What::Send, EPIPE);
        t.lab.calm();
        t.read((0, 1), Ok(2), b"x");
        t.read(0, Err(no(EPIPE)), b"");
        t.ask(1, 3);
        t.lab.calm();
        assert_eq!(dial::come(t, 0), "2:3\n", "the row is free again");
    });
}

/// a lane given back before the error was read: no error is left
#[test]
fn forget() {
    world::run::<pools::Users>(1, 1, |t| {
        keep(t);
        t.ask(0, 5);
        t.lab.calm();
        assert_eq!(t.got(0), "1:5\n");
        t.say(0, &[far::done(1, b"", 5)]);
        t.lab.calm();
        t.say(0, &[far::bad()]);
        t.lab.calm();
        for act in [askers::Act::Look, askers::Act::End, askers::Act::Free] {
            t.tell(0, act);
        }
        t.lab.calm();
        assert_eq!(t.note(0).seen, Some(askers::Seen::Done(Ok(5))));
        t.ask(0, 9);
        t.lab.calm();
        assert_eq!(dial::calls(t), [(0, 1)]);
        assert_eq!(dial::come(t, 0), "2:9\n");
        t.say(0, &[far::done(2, b"", 9)]);
        t.lab.calm();
        t.read(0, Ok(9), b"");
    });
}

/// asks as the lane breaks, before the bell: the question fails and is not sent
#[test]
fn stale() {
    world::run::<pools::Users>(2, 2, |t| {
        use crate::far::want;
        t.stand(2);
        t.say(1, &[want(1)]);
        t.lab.calm();
        assert_eq!(t.got(0), "0:1\n");
        t.say(0, &[far::done(0, b"", 1)]);
        t.lab.calm();
        t.say(0, &[far::bad()]);
        t.say(1, &[want(2)]);
        t.lab.calm();
        let sees = [
            askers::Seen::Idle(None),
            askers::Seen::Done(Ok(1)),
            askers::Seen::Idle(None),
            askers::Seen::Done(Err(desk::Miss::Long)),
        ];
        assert_eq!(t.lab.work.host.lines[1].book.sees, sees);
        assert_eq!(dial::come(t, 0), "", "not on the next lane either");
        assert_eq!(t.lab.work.host.takes.len(), 1);
    });
}

/// a keeper wakes its lane, and nobody else's
#[test]
fn wakes() {
    world::run::<pools::Users>(1, 2, |t| {
        keep(t);
        t.tell(1, askers::Act::Wake);
        t.pass();
        assert!(!t.is_called(0), "asker 1 keeps no lane");
        t.tell(0, askers::Act::Wake);
        t.pass();
        assert!(t.is_called(0));
        t.say(0, &[far::bad()]);
        t.lab.calm();
        t.tell(0, askers::Act::Wake);
        t.pass();
        assert!(!t.is_called(0), "the lane broke");
    });
}

/// a bit for each of four askers: it keeps its lane for a second question
#[derive(Clone, Copy)]
struct Kinds(u8);

impl Kinds {
    fn is_kept(self, who: u8) -> bool {
        self.0 >> who & 1 != 0
    }

    /// answers a lane and checks that a kept one serves only its keeper: the count
    fn answer(self, t: &mut World<'_, '_>, row: u32, own: &mut Option<u8>) -> usize {
        let orders = tag::orders(&t.got(row));
        let mut words = Vec::new();
        for &(number, query) in &orders {
            let who = query % 4;
            let is_own = own.is_none_or(|own| own == who);
            assert!(is_own, "{who} on the lane of {own:?}");
            *own = self.is_kept(who).then_some(who);
            words.push(far::done(number, b"", query));
        }
        if !words.is_empty() {
            t.say(row, &words);
        }
        orders.len()
    }

    /// four askers at once; the lane that takes question number `cut` breaks
    fn serve(self, lanes: u32, is_coy: bool, cut: Option<usize>) {
        use crate::world::held;
        held::<pools::Users>(&[lanes], lanes, |t| {
            for row in 0..lanes {
                t.up(row);
            }
            (t.lab.work.host.law.is_coy, t.lab.work.host.law.cut) = (is_coy, cut);
            for who in 0..4 {
                let ask = askers::Ask {
                    keep: self.is_kept(who).then_some(who),
                    ..askers::Ask::from(who)
                };
                t.ask(u32::from(who), ask);
            }
            let mut owns = [None; 2];
            let (mut answers, mut open, mut ends) = (0, 4, Vec::new());
            while open != 0 {
                let rest = t.lab.calm();
                for (row, _) in dial::calls(t) {
                    owns[row as usize] = None;
                    t.up(row);
                }
                for (row, own) in (0..lanes).zip(&mut owns) {
                    answers += self.answer(t, row, own);
                }
                t.lab.calm();
                let told = t.rung();
                assert!(!told.is_empty(), "{open} wait for ever, {rest:?}");
                for who in told {
                    let query = match t.look(who) {
                        askers::Seen::Idle(_) => continue,
                        askers::Seen::Done(Ok(query)) => query,
                        seen => {
                            assert_eq!(seen, askers::Seen::Done(Err(desk::Miss::Long)));
                            t.tell(who, askers::Act::End);
                            (answers, open) = (answers + 1, open - 1);
                            continue;
                        }
                    };
                    t.tell(who, askers::Act::End);
                    let own = query % 4;
                    if self.is_kept(own) && query < 4 {
                        let next = askers::Ask {
                            keep: Some(9),
                            ..askers::Ask::from(query + 4)
                        };
                        t.ask(who, next);
                        continue;
                    }
                    open -= 1;
                    if self.is_kept(own) {
                        assert_eq!(t.look(who), askers::Seen::Idle(Some(own)));
                        t.tell(who, askers::Act::Free);
                        owns = owns.map(|lane| lane.filter(|&lane| lane != own));
                        ends.push(own);
                    }
                }
            }
            t.lab.calm();
            assert_eq!(answers, t.lab.work.host.takes.len(), "one for each");
            let lines = t.lab.work.host.lines.iter();
            let mut resets: Vec<_> = lines.flat_map(|line| line.book.resets.clone()).collect();
            resets.sort_unstable();
            ends.sort_unstable();
            assert_eq!(resets, ends);
            if cut.is_none() {
                assert!((0..4).filter(|&who| self.is_kept(who)).eq(ends));
            }
        });
    }
}

/// a kept lane serves its keeper alone, also when lanes break
#[test]
fn alone() {
    for kinds in (0..1 << 4).map(Kinds) {
        for lanes in [1, 2] {
            for is_coy in [false, true] {
                kinds.serve(lanes, is_coy, None);
                for cut in 1..=8 {
                    kinds.serve(lanes, is_coy, Some(cut));
                }
            }
        }
    }
}
