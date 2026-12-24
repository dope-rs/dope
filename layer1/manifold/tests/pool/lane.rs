use crate::{askers, far, pools, world};
use dope_manifold::desk;
use dope_test::play;

/// a question with bytes
fn note(query: u8, bytes: &'static [u8]) -> askers::Ask {
    askers::Ask {
        query,
        note: Some(bytes),
        ..Default::default()
    }
}

/// a question dropped before a lane has it, and one dropped after
#[test]
fn over() {
    world::run::<pools::Users>(1, 1, |t| {
        t.stand(1);
        let turns = t.lab.work.host.lines[0].book.turns;
        t.ask(0, 0);
        t.tell(0, askers::Act::End);
        t.pass();
        t.pass();
        assert_eq!(t.got(0), "");
        assert_eq!(t.lab.work.host.lines[0].book.turns, turns);
        t.ask(1, 1);
        t.ask(2, 2);
        t.pass();
        assert_eq!(t.got(0), "0:1\n1:2\n");
        t.tell(1, askers::Act::End);
        t.pass();
        assert!(t.is_called(0));
        t.pass();
        assert_eq!(t.lab.work.host.lines[0].book.gone, [0]);
        assert!(t.order(0, 0).is_left() && !t.order(0, 1).is_left());
        t.say(0, &[far::done(0, b"a", 1), far::part(1, b"bc")]);
        t.pass();
        assert_eq!(t.rung(), [2]);
        t.tell(2, askers::Act::End);
        t.pass();
        assert!(t.is_called(0));
        assert!(t.peer(0).is_flying(play::What::Recv), "the page went home");
        t.say(0, &[far::done(1, b"", 2)]);
        t.pass();
        assert_eq!(t.rung(), []);
    });
}

/// a lane hears once of each dropped order, unless it ended before
#[test]
fn left() {
    world::run::<pools::Users>(1, 1, |t| {
        t.stand(1);
        for id in 0..4 {
            t.ask(id, id as u8);
        }
        t.pass();
        assert_eq!(t.got(0), "0:0\n1:1\n2:2\n3:3\n");
        assert_eq!(t.lab.work.host.lines[0].book.gone, []);
        t.tell(2, askers::Act::End);
        t.tell(0, askers::Act::Quit);
        t.tell(3, askers::Act::End);
        t.pass();
        assert!(t.is_called(0));
        t.say(0, &[far::done(3, b"", 3)]);
        t.pass();
        assert_eq!(t.lab.work.host.lines[0].book.gone, [0, 2]);
        assert!(t.order(0, 0).is_left() && t.order(0, 2).is_left());
        t.say(0, &[0, 1, 2].map(|number| far::done(number, b"", number)));
        t.pass();
        t.read(1, Ok(1), b"");
        t.ask(4, 4);
        t.pass();
        assert_eq!(t.got(0), "3:4\n");
        assert!(!t.order(0, 3).is_left(), "it is another's now");
        t.say(0, &[far::part(3, &[b'1'; 41])]);
        t.pass();
        assert_eq!(t.lab.work.host.lines[0].book.gone, [0, 2, 3]);
        t.read(4, Err(desk::Miss::Long), b"");
        t.say(0, &[far::done(3, b"", 4)]);
        t.pass();
        assert_eq!(t.rung(), [1, 4]);
    });
}

/// two lanes share the line of their group, and the groups take turns
#[test]
fn share() {
    for (count, more, less) in [(4, 2, 2), (9, 5, 4)] {
        use crate::world::held;
        held::<pools::Users>(&[2, 2], 4, |t| {
            use crate::world::Host;
            for row in 0..4 {
                t.up(row);
            }
            t.lab.work.host.law.is_echo = true;
            for id in 0..2 * count {
                let group = Some(usize::from(id >= count));
                t.ask(
                    id,
                    askers::Ask {
                        group,
                        ..Default::default()
                    },
                );
            }
            t.pass();
            let Host { takes, lines, .. } = &t.lab.work.host;
            let turns = takes.chunk_by(|one, next| one == next);
            let turns: Vec<_> = turns.map(|all| (lines[all[0]].serves, all.len())).collect();
            assert_eq!(turns, [(0, more), (1, more), (0, less), (1, less)]);
        });
    }
}

/// adjacent pieces merge, any other waits until the page is read
#[test]
fn parts() {
    world::run::<pools::Users>(1, 1, |t| {
        t.stand(1);
        t.lab.work.host.law.piece = 1;
        t.ask(0, 0);
        t.ask(1, 1);
        t.pass();
        assert_eq!(t.got(0), "0:0\n1:1\n");
        t.tell(0, askers::Act::Take(10));
        let words = [
            far::part(0, b"ab"),
            far::done(1, b"c", 2),
            far::part(0, b"d"),
        ];
        t.say(0, &words);
        t.pass();
        assert_eq!(t.note(0).heard(), b"ab");
        assert_eq!(t.lab.work.host.lines[0].book.stops, 1);
        assert_eq!(t.order(0, 0).credit(), 37);
        t.read(1, Ok(2), b"c");
        assert_eq!(t.take(0, 10), b"d");
        t.say(0, &[far::done(0, b"", 1)]);
        t.pass();
        t.read(0, Ok(1), b"");
    });
}

/// one byte too many ends only that answer, with or without an asker
#[test]
fn long() {
    for is_gone in [false, true] {
        world::run::<pools::Users>(1, 1, |t| {
            t.stand(1);
            t.ask(0, 0);
            t.ask(1, 1);
            t.pass();
            assert_eq!(t.got(0), "0:0\n1:1\n");
            if is_gone {
                t.tell(0, askers::Act::End);
                t.pass();
            }
            let long = far::part(0, &[b'1'; 41]);
            t.say(0, &[long, far::done(0, b"1", 1), far::done(1, b"1", 2)]);
            t.pass();
            assert_eq!(t.rung(), if is_gone { &[1][..] } else { &[0, 1] });
            if !is_gone {
                t.read(0, Err(desk::Miss::Long), b"");
            }
            t.read(1, Ok(2), b"1");
        });
    }
}

/// a piece and a failure in one landing: only the failure is seen
#[test]
fn torn() {
    for (word, why) in [
        (far::again(0), desk::Miss::Lost),
        (far::part(0, &[b'1'; 37]), desk::Miss::Long),
    ] {
        world::run::<pools::Users>(1, 1, |t| {
            t.stand(1);
            t.ask(0, 1);
            t.pass();
            assert_eq!(t.got(0), "0:1\n");
            t.say(0, &[far::part(0, b"half"), word]);
            t.pass();
            assert!(t.peer(0).is_flying(play::What::Recv));
            t.read(0, Err(why), b"");
        });
    }
}

/// leaves in the turn in which a piece arrives: the page is returned
#[test]
fn leave() {
    for act in [askers::Act::End, askers::Act::Quit] {
        world::run::<pools::Users>(1, 1, |t| {
            t.stand(1);
            t.ask(0, 1);
            t.pass();
            assert_eq!(t.got(0), "0:1\n");
            t.say(0, &[far::part(0, b"some")]);
            t.pass();
            t.tell(0, act);
            t.say(0, &[far::part(0, b"more")]);
            t.pass();
            assert!(t.peer(0).is_flying(play::What::Recv));
            t.pass();
            assert_eq!(t.lab.work.host.lines[0].book.gone, [0]);
            t.ask(0, 2);
            t.pass();
            assert_eq!(t.got(0), "1:2\n");
            t.say(0, &[far::done(0, b"rest", 1), far::done(1, b"new", 2)]);
            t.pass();
            t.read(0, Ok(2), b"new");
        });
    }
}

/// a refused question, and one limited to three bytes
#[test]
fn refused() {
    world::run::<pools::Users>(1, 1, |t| {
        use crate::pools::{BAD, FEW};
        t.stand(1);
        t.ask(0, note(BAD, b"key=val;"));
        t.ask(1, FEW);
        t.ask(2, note(2, b"key=val;"));
        t.pass();
        assert_eq!(t.got(0), "0:201\n1:2 key=val;\n");
        t.read(0, Err(desk::Miss::Long), b"");
        assert_eq!(t.order(0, 0).credit(), 3);
        assert_eq!(t.order(0, 1).credit(), 40);
        t.say(0, &[far::done(0, b"four", 1), far::done(1, b"four", 1)]);
        t.pass();
        t.read(1, Err(desk::Miss::Long), b"");
        t.read(2, Ok(1), b"four");
    });
}

/// notes arrive as written, and a dropped note never
#[test]
fn notes() {
    world::run::<pools::Users>(1, 1, |t| {
        t.stand(1);
        t.ask(0, note(1, b"key=val;"));
        t.tell(1, askers::Act::Drop(b"key=lost"));
        t.ask(1, note(2, b"key=other"));
        t.tell(2, askers::Act::Drop(b"nothing"));
        t.pass();
        assert_eq!(t.got(0), "0:1 key=val;\n1:2 key=other\n");
        assert!(t.order(0, 0).is_fin() && t.order(0, 0).bytes().is_empty());
        assert_eq!(t.look(2), askers::Seen::Idle(None));
    });
}

/// a question replaced in the same turn: only the second is sent
#[test]
fn anew() {
    world::run::<pools::Users>(1, 1, |t| {
        t.stand(1);
        t.ask(0, note(1, b"key=val;"));
        t.tell(0, askers::Act::End);
        t.ask(0, note(2, b"new"));
        t.pass();
        assert_eq!(t.got(0), "0:2 new\n");
    });
}

/// more notes than a page holds, two of them dropped: the rest arrive in order
#[test]
fn many() {
    const NOTES: [&[u8]; 9] = [
        b"0", b"11", b"222", b"3333", b"44444", b"555555", b"6666666", b"7", b"88",
    ];
    for most in [1, usize::MAX] {
        world::run::<pools::Users>(1, 1, |t| {
            t.stand(1);
            t.lab.work.host.law.most = most;
            for (id, bytes) in (0..).zip(NOTES) {
                t.ask(id, note(id as u8, bytes));
            }
            t.tell(1, askers::Act::Quit);
            t.tell(8, askers::Act::Quit);
            t.pass();
            for ids in [&[0, 2, 3, 4][..], &[5, 6, 7]] {
                let mut text = String::new();
                for (number, &id) in ids.iter().enumerate() {
                    let bytes = str::from_utf8(NOTES[id]).expect("text");
                    let (head, rest) = bytes.split_at(bytes.len().min(most));
                    text += &format!("{number}:{id} {head}\n");
                    let mut order = t.order(0, number);
                    assert_eq!(order.bytes(), rest.as_bytes());
                    assert_eq!(order.is_fin(), rest.is_empty());
                    order.taken(8);
                    assert!(order.is_fin());
                }
                assert_eq!(t.got(0), text);
                let numbers = (0..ids.len() as u8).map(|number| far::done(number, b"", 0));
                t.say(0, &numbers.collect::<Vec<_>>());
                t.pass();
            }
        });
    }
}

/// a half-taken question stays in place, though its asker leaves and others write
#[test]
fn stay() {
    world::run::<pools::Users>(1, 1, |t| {
        t.stand(1);
        t.lab.work.host.law.most = 4;
        for id in 0..2 {
            t.ask(id, note(1, b"key=val;"));
        }
        t.pass();
        assert_eq!(t.got(0), "0:1 key=\n1:1 key=\n");
        t.tell(0, askers::Act::Quit);
        t.pass();
        for id in 2..4 {
            t.ask(id, note(2, b"new=one;"));
        }
        t.pass();
        assert_eq!(t.got(0), "2:2 new=\n3:2 new=\n");
        for (number, bytes) in [b"val;", b"val;", b"one;", b"one;"].into_iter().enumerate() {
            assert_eq!(t.order(0, number).bytes(), bytes);
        }
        assert!(t.order(0, 0).is_left());
        assert_eq!(t.look(1), askers::Seen::Busy);
        assert!(!t.note(1).state.is_sent);
        t.order(0, 1).taken(4);
        t.look(1);
        assert!(t.note(1).state.is_sent);
    });
}

/// a half-sent question that is dropped: the lane still gets the rest
#[test]
fn start() {
    world::run::<pools::Users>(1, 1, |t| {
        t.stand(1);
        t.lab.work.host.law.most = 3;
        t.ask(0, note(1, b"key=val;"));
        t.pass();
        assert_eq!(t.got(0), "0:1 key\n");
        assert_eq!(t.look(0), askers::Seen::Busy);
        assert!(!t.note(0).state.is_sent);
        t.tell(0, askers::Act::End);
        t.pass();
        let mut order = t.order(0, 0);
        assert!(order.is_left() && !order.is_fin());
        assert_eq!(order.bytes(), b"=val;");
        order.taken(5);
        assert!(order.is_fin());
        t.say(0, &[far::done(0, b"", 1)]);
        t.pass();
        assert_eq!(t.look(0), askers::Seen::Idle(None));
    });
}

/// `is_whole` is kept only for a failure with an unknown outcome
#[test]
fn whole() {
    for (most, is_open, is_whole) in [
        (0, false, false),
        (7, false, false),
        (8, true, false),
        (8, false, true),
    ] {
        world::run::<pools::Users>(1, 1, |t| {
            use crate::far::fail;
            use libc::ECONNRESET;
            t.stand(1);
            t.lab.work.host.law.most = most;
            let ask = askers::Ask {
                is_open,
                ..note(1, b"key=val;")
            };
            t.ask(0, ask);
            t.tell(0, askers::Act::Look);
            t.pass();
            assert!(!t.note(0).state.is_whole, "it stands in line");
            t.look(0);
            assert_eq!(t.note(0).state.is_whole, is_whole);
            t.got(0);
            t.say(0, &[fail(0)]);
            t.pass();
            assert_eq!(t.look(0), askers::Seen::Done(Err(desk::Miss::Lost)));
            assert!(
                !t.note(0).state.is_whole,
                "the far side knows that it did not"
            );
            t.tell(0, askers::Act::End);
            t.ask(0, ask);
            t.pass();
            t.look(0);
            assert_eq!(t.note(0).state.is_whole, is_whole);
            t.got(0);
            t.peer(0).fail(play::What::Recv, ECONNRESET);
            t.pass();
            let seen = t.look(0);
            assert!(matches!(
                seen,
                askers::Seen::Done(Err(desk::Miss::Refused(_)))
            ));
            assert_eq!(t.note(0).state.is_whole, is_whole, "{most}");
        });
    }
}

/// the same for an answer that was too long
#[test]
fn spent() {
    for (most, is_open, is_whole) in [(7, false, false), (8, true, false), (8, false, true)] {
        world::run::<pools::Users>(1, 1, |t| {
            t.stand(1);
            t.lab.work.host.law.most = most;
            for number in 0..3 {
                use crate::far::lose;
                t.ask(
                    0,
                    askers::Ask {
                        is_open,
                        ..note(1, b"key=val;")
                    },
                );
                t.pass();
                t.got(0);
                match number {
                    0 => t.say(0, &[far::part(0, &[b'1'; 41])]),
                    1 => {
                        let host = &mut t.lab.work.host;
                        let tag = host.tag(0, 1);
                        tag.whole(&mut host.desk, vec![b'1'; 41], 1);
                    }
                    _ => t.say(0, &[lose(2)]),
                }
                t.pass();
                assert_eq!(t.look(0), askers::Seen::Done(Err(desk::Miss::Long)));
                assert_eq!(t.note(0).state.is_whole, is_whole, "{most} {number}");
                t.tell(0, askers::Act::End);
                t.pass();
                if number == 0 {
                    assert!(t.order(0, 0).is_left());
                }
            }
        });
    }
}

/// orders end in any order, between pieces of others
#[test]
fn tags() {
    world::run::<pools::Users>(1, 1, |t| {
        t.stand(1);
        for id in 0..4 {
            t.ask(id, id as u8);
        }
        t.pass();
        assert_eq!(t.got(0), "0:0\n1:1\n2:2\n3:3\n");
        t.say(
            0,
            &[
                far::part(0, b"a"),
                far::done(2, b"", 2),
                far::part(0, b"b"),
                far::done(0, b"", 0),
                far::part(1, b"c"),
                far::done(3, b"", 3),
                far::part(1, b"d"),
            ],
        );
        t.lab.calm();
        assert_eq!(t.order(0, 1).credit(), 38);
        t.say(0, &[far::done(1, b"", 1)]);
        t.pass();
        for (id, bytes) in (0..).zip([&b"ab"[..], b"cd", b"", b""]) {
            t.read(id, Ok(id as u8), bytes);
        }
    });
}

/// a piece is read while the same receive goes on
#[test]
fn front() {
    world::run::<pools::Users>(1, 1, |t| {
        t.stand(1);
        t.lab.work.host.law.is_slow = true;
        t.ask(0, 0);
        t.pass();
        assert_eq!(t.got(0), "0:0\n");
        let frame = far::done(0, b"abcd", 1);
        let (head, tail) = frame.split_at(frame.len() - 2);
        t.peer(0).bytes(head);
        t.pass();
        assert_eq!(t.rung(), []);
        let room = t.peer(0).room();
        assert_eq!(room, 256 - head.len());
        t.lab.work.host.law.is_slow = false;
        t.lab.work.host.lines[0].wake.expect("a turn").wake();
        t.tell(0, askers::Act::Take(1));
        t.pass();
        assert_eq!(t.rung(), [0]);
        assert_eq!(t.note(0).heard(), b"a");
        assert_eq!(t.peer(0).room(), room);
        t.peer(0).bytes(tail);
        t.pass();
        t.read(0, Ok(1), b"bcd");
    });
}

/// the peer closes after half an answer: an error without bytes, and the row has its page again
#[test]
fn ended() {
    world::run::<pools::Users>(1, 1, |t| {
        t.stand(1);
        t.lab.work.host.law.is_slow = true;
        t.ask(0, 0);
        t.pass();
        assert_eq!(t.got(0), "0:0\n");
        t.peer(0).bytes(&far::done(0, b"abcd", 1)[..6]);
        t.pass();
        assert_eq!(t.rung(), []);
        t.lab.work.host.law.is_slow = false;
        t.peer(0).bytes(b"");
        t.pass();
        assert_eq!(t.rung(), [0]);
        t.read(0, Err(desk::Miss::Lost), b"");
        t.up(0);
        t.ask(0, 1);
        t.pass();
        assert_eq!(t.got(0), "1:1\n");
        t.say(0, &[far::done(1, b"abcd", 1)]);
        t.pass();
        t.read(0, Ok(1), b"abcd");
    });
}

/// answers in any order in separate landings, one asker may have left
#[test]
fn routed() {
    for order in [[0, 1, 2], [2, 0, 1], [1, 2, 0], [2, 1, 0]] {
        for gone in 0..4 {
            world::run::<pools::Users>(1, 1, |t| {
                t.stand(1);
                for id in 0..3 {
                    t.ask(id, id as u8);
                }
                t.pass();
                assert_eq!(t.got(0), "0:0\n1:1\n2:2\n");
                if gone != 3 {
                    t.tell(gone, askers::Act::Quit);
                    t.pass();
                    assert!(t.is_called(0));
                    t.pass();
                }
                for id in order {
                    let bytes = [b'b' + id];
                    t.say(0, &[far::done(id, &bytes, id)]);
                    t.pass();
                    let id = u32::from(id);
                    if id == gone {
                        assert_eq!(t.rung(), []);
                    } else {
                        assert_eq!(t.rung(), [id]);
                        t.read(id, Ok(id as u8), &bytes);
                    }
                    assert!(t.peer(0).is_flying(play::What::Recv));
                }
            });
        }
    }
}

/// a retry is allowed unless a byte was seen, and nothing is rung for an asker that left
#[test]
fn again() {
    for is_seen in [false, true] {
        world::run::<pools::Users>(1, 1, |t| {
            t.stand(1);
            t.ask(0, 0);
            t.ask(4, note(1, b"key=val;"));
            t.pass();
            assert_eq!(t.got(0), "0:0\n1:1 key=val;\n");
            t.tell(0, askers::Act::Quit);
            t.pass();
            if is_seen {
                t.tell(4, askers::Act::See);
            }
            t.say(0, &[far::again(0), far::part(1, b"0123456789")]);
            t.pass();
            assert_eq!(t.rung(), [4]);
            t.say(0, &[far::again(1)]);
            t.pass();
            assert_eq!(t.rung(), [4]);
            t.look(4);
            assert_eq!(t.note(4).state.is_again, !is_seen);
            t.note(4).heard();
            t.read(4, Err(desk::Miss::Lost), b"");
            t.ask(4, note(1, b"key=val;"));
            t.pass();
            assert_eq!(t.got(0), "2:1 key=val;\n");
            assert_eq!(t.order(0, 2).credit(), 40);
            t.say(0, &[far::done(2, b"abc", 1)]);
            t.pass();
            t.read(4, Ok(1), b"abc");
        });
    }
}

/// a body is sent in parts while a piece of an early answer is open
#[test]
fn early() {
    world::run::<pools::Users>(1, 1, |t| {
        t.stand(1);
        t.lab.work.host.body = Some(&[b'x'; 1000]);
        t.ask(0, 0);
        t.pass();
        t.say(0, &[far::part(0, b"ab")]);
        assert_eq!(t.peer(0).sent(100).len(), 100);
        t.pass();
        assert_eq!(t.take(0, 10), b"ab");
        assert_eq!(t.got(0).len(), "0:0\n".len() + 900);
        t.say(0, &[far::done(0, b"c", 1)]);
        t.pass();
        t.read(0, Ok(1), b"c");
    });
}
