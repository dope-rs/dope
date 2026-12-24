use crate::{askers, far, pools, world};
use dope_test::play;

/// an endless answer: only new credit calls the lane
#[test]
fn listen() {
    use crate::pools::Posts;
    world::run::<Posts>(1, 1, |t| {
        use crate::askers::Ask;
        t.stand(1);
        let ask = Ask {
            query: 1,
            keep: Some(0),
            ..Default::default()
        };
        t.ask(0, ask);
        t.pass();
        assert_eq!(t.got(0), "0:1\n");
        for bytes in [b"first!", b"second", b"third!"] {
            assert_eq!(t.order(0, 0).credit(), 8);
            t.say(0, &[far::part(0, bytes)]);
            t.pass();
            assert_eq!(t.rung(), [0]);
            assert_eq!(t.order(0, 0).credit(), 2);
            assert!(t.peer(0).is_flying(play::What::Recv), "the page went home");
            assert_eq!(t.look(0), askers::Seen::Busy);
            assert_eq!(t.take(0, 6), bytes);
            assert_eq!(t.order(0, 0).credit(), 2);
            assert!(!t.is_called(0));
            t.tell(0, askers::Act::More(6));
            t.pass();
            assert!(t.is_called(0));
            t.pass();
        }
    });
}

/// a long answer beside two short ones, all in the same pages
#[test]
fn feed() {
    world::run::<pools::Users>(1, 1, |t| {
        t.stand(1);
        for id in 0..3 {
            t.ask(id, id as u8);
        }
        t.pass();
        assert_eq!(t.got(0), "0:0\n1:1\n2:2\n");
        for (id, own, other) in [(1, b"a", b"A"), (2, b"b", b"B")] {
            t.tell(0, askers::Act::Take(1));
            t.tell(id, askers::Act::Take(1));
            t.say(0, &[far::part(0, own), far::done(id as u8, other, 7)]);
            t.pass();
            assert_eq!(t.rung(), [0, id]);
            assert_eq!(
                (t.note(0).heard(), t.note(id).heard()),
                (own.into(), other.into())
            );
            assert!(t.peer(0).is_flying(play::What::Recv));
            t.read(id, Ok(7), b"");
            assert_eq!(t.look(0), askers::Seen::Busy);
        }
        t.say(0, &[far::done(0, b"", 0)]);
        t.pass();
        t.read(0, Ok(0), b"");
    });
}

/// a slow reader blocks only itself
#[test]
fn consume() {
    world::run::<pools::Users>(1, 1, |t| {
        t.stand(1);
        for id in 0..3 {
            t.ask(id, 20);
        }
        t.pass();
        assert_eq!(t.got(0), "0:20\n1:20\n2:20\n");
        for round in 0..4 {
            let piece = |id: u8| [b'a' + 3 * round + id; 10];
            let mut words = vec![far::part(1, &piece(1)), far::part(2, &piece(2))];
            let left = t.order(0, 0).credit();
            assert_eq!(left, [20, 10, 0, 0][usize::from(round)]);
            if left != 0 {
                words.insert(0, far::part(0, &piece(0)));
            }
            t.say(0, &words);
            t.pass();
            assert!(t.peer(0).is_flying(play::What::Recv));
            for id in 1..3 {
                assert_eq!(t.order(0, id as usize).credit(), 10);
                assert_eq!(t.take(id, 10), piece(id as u8));
                t.tell(id, askers::Act::More(10));
                t.pass();
                assert_eq!(t.order(0, id as usize).credit(), 20);
            }
        }
        assert_eq!(t.take(0, 10), [b'a'; 10]);
        assert_eq!(t.take(0, 10), [b'd'; 10]);
        assert_eq!(t.take(0, 10), b"");
        t.say(0, &[0, 1, 2].map(|number| far::done(number, b"", number)));
        t.pass();
        for id in 0..3 {
            t.read(id, Ok(id as u8), b"");
        }
    });
}

/// a copied answer is read in pieces of any size
#[test]
fn through() {
    world::run::<pools::Users>(1, 1, |t| {
        t.stand(1);
        let bytes = b"abcdefghijklmnopqrst";
        for (size, number) in (1..=20).zip((0..4).cycle()) {
            t.ask(0, 0);
            t.pass();
            assert_eq!(t.got(0), format!("{number}:0\n"));
            t.say(0, &[far::done(number, bytes, 0)]);
            t.pass();
            assert!(t.peer(0).is_flying(play::What::Recv));
            for piece in bytes.chunks(size) {
                assert_eq!(t.look(0), askers::Seen::Done(Ok(0)));
                assert_eq!(t.take(0, size), piece);
            }
            t.read(0, Ok(0), b"");
        }
    });
}

/// an endless pool has no credit and copies nothing
#[test]
fn endless() {
    use crate::pools::Events;
    world::run::<Events>(1, 1, |t| {
        t.stand(1);
        t.ask(0, 1);
        t.pass();
        assert_eq!(t.got(0), "0:1\n");
        for bytes in [b"ab", b"cd", b"ef"] {
            t.say(0, &[far::part(0, bytes)]);
            t.pass();
            assert_eq!(t.order(0, 0).credit(), u32::MAX);
            assert_eq!(t.look(0), askers::Seen::Busy);
            assert!(!t.peer(0).is_flying(play::What::Recv), "the page is held");
            assert_eq!(t.take(0, 2), bytes);
            assert!(t.peer(0).is_flying(play::What::Recv));
        }
    });
}
