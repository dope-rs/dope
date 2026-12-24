use crate::{askers, far, pools, world};
use dope_manifold::desk;

/// four pieces read as one answer, and the reply can be taken
#[test]
fn gather() {
    world::run::<pools::Users>(1, 1, |t| {
        t.stand(1);
        for number in 0..2 {
            t.ask(0, 1);
            t.pass();
            assert_eq!(t.got(0), format!("{number}:1\n"));
            for part in [b"0123456789ab", b"cdefghijklmn", b"opqrstuvwxyz"] {
                use dope_test::play::What;
                t.say(0, &[far::part(number, part)]);
                t.pass();
                assert!(t.peer(0).is_flying(What::Recv));
            }
            t.tell(0, askers::Act::See);
            t.tell(0, askers::Act::Reply);
            t.say(0, &[far::done(number, b"!", 7)]);
            t.pass();
            assert_eq!(t.note(0).heard(), b"0123456789abcdefghijklmnopqrstuvwxyz!");
            assert_eq!(t.note(0).reply, None, "not before it is ended");
            assert_eq!(t.take(0, 10), b"0123456789");
            for act in [
                askers::Act::Take(usize::MAX),
                askers::Act::End,
                askers::Act::Reply,
            ] {
                t.tell(0, act);
            }
            t.pass();
            assert_eq!(t.note(0).heard(), b"abcdefghijklmnopqrstuvwxyz!");
            assert_eq!(t.note(0).reply, Some(7));
        }
    });
}

/// an answer of the largest size
#[test]
fn whole() {
    world::run::<pools::Users>(1, 1, |t| {
        t.stand(1);
        t.ask(0, 1);
        t.pass();
        assert_eq!(t.got(0), "0:1\n");
        t.say(0, &[far::done(0, &[b'5'; 40], 3)]);
        t.pass();
        t.read(0, Ok(3), &[b'5'; 40]);
    });
}

/// an answer in a buffer of the lane: largest size, too long, and empty
#[test]
fn given() {
    world::run::<pools::Users>(1, 1, |t| {
        t.stand(1);
        let long = Err(desk::Miss::Long);
        for (at, (size, said)) in [(40, Ok(3)), (41, long), (0, Ok(3))]
            .into_iter()
            .enumerate()
        {
            t.ask(0, 1);
            t.pass();
            assert_eq!(t.got(0), format!("{at}:1\n"));
            let host = &mut t.lab.work.host;
            let tag = host.tag(0, at);
            tag.whole(&mut host.desk, vec![5; size], 3);
            t.read(0, said, &vec![5; if said.is_ok() { size } else { 0 }]);
        }
        t.ask(0, 1);
        t.pass();
        assert_eq!(t.got(0), "3:1\n");
        t.say(0, &[far::part(3, b"first ")]);
        t.pass();
        let host = &mut t.lab.work.host;
        let tag = host.tag(0, 3);
        tag.whole(&mut host.desk, b"and last".to_vec(), 4);
        t.read(0, Ok(4), b"first and last");
    });
}

/// a retry before a byte was seen, without bytes of the first answer
#[test]
fn renew() {
    world::run::<pools::Users>(1, 1, |t| {
        use crate::far::again;
        t.stand(1);
        t.ask(0, 1);
        t.pass();
        assert_eq!(t.got(0), "0:1\n");
        t.say(0, &[far::part(0, b"an old one")]);
        t.pass();
        assert_eq!(t.order(0, 0).credit(), 30);
        t.say(0, &[again(0)]);
        t.pass();
        assert_eq!(t.look(0), askers::Seen::Done(Err(desk::Miss::Lost)));
        assert!(t.note(0).state.is_again);
        t.tell(0, askers::Act::End);
        t.tell(0, askers::Act::Reply);
        t.ask(0, 1);
        t.pass();
        assert_eq!(t.note(0).reply, None, "there is none to take");
        assert_eq!(t.got(0), "1:1\n");
        assert_eq!(t.order(0, 1).credit(), 40);
        t.say(0, &[far::part(1, b"a new")]);
        t.pass();
        t.say(0, &[far::done(1, b" one", 2)]);
        t.pass();
        t.read(0, Ok(2), b"a new one");
    });
}

/// one byte too many: an error without bytes, and none in the next answer
#[test]
fn long() {
    world::run::<pools::Users>(1, 1, |t| {
        t.stand(1);
        t.ask(0, 1);
        t.pass();
        assert_eq!(t.got(0), "0:1\n");
        t.say(0, &[far::part(0, &[b'1'; 30])]);
        t.pass();
        t.say(0, &[far::part(0, &[b'2'; 11])]);
        t.pass();
        t.read(0, Err(desk::Miss::Long), b"");
        t.ask(0, 20);
        for act in [
            askers::Act::Look,
            askers::Act::Take(usize::MAX),
            askers::Act::More(100),
            askers::Act::End,
        ] {
            t.tell(0, act);
        }
        t.pass();
        assert_eq!(t.note(0).seen, Some(askers::Seen::Busy));
        assert_eq!(t.note(0).heard(), b"");
        assert_eq!(t.got(0), "", "it was dropped in the same turn");
    });
}
