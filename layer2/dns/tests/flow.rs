pub mod common;

use common::{answer, bench};
use dope_test::play;

const REFUSED: i32 = libc::ECONNREFUSED;
const NAME: &[&str] = &["api.example:443"];
const SITE: bench::At = bench::At::Site(0);

fn talk(t: &mut bench::Bench<'_, '_>) {
    t.turns.come(SITE, Ok(()));
    t.turns.sent(SITE);
    t.turns.bytes(SITE, b"!");
}

#[test]
fn found() {
    bench::Bench::run(NAME, 1, |t| {
        t.ask();
        assert!(
            !t.turns.contains(SITE, play::What::Connect),
            "nobody to dial yet"
        );
        assert_eq!(t.server(), "127.0.0.1:53");
        let query = b"\0\x1d\0\0\x01\0\0\x01\0\0\0\0\0\0\x03api\x07example\0\0\x01\0\x01\
                      \0\x1d\0\x01\x01\0\0\x01\0\0\0\0\0\0\x03api\x07example\0\0\x1c\0\x01";
        assert_eq!(t.query(), query, "both questions at once");
        let six = t.dns.sign(&answer::Answer::part(28, 90, &[1]));
        t.answer(&six);
        t.turns.pass(1_000);
        assert!(t.log().is_empty(), "few machines have a way to it");
        let four = t.dns.sign(&answer::Answer::part(1, 60, &[1, 2]));
        t.answer(&four);
        let peers = "[10.0.0.1:443, 10.0.0.2:443, [2001:db8::1]:443]+0 60s Some([3, 0, 0])";
        assert_eq!(t.log(), [peers]);
        assert_eq!(
            t.turns.peer(SITE),
            "10.0.0.1:443",
            "for the request that waits"
        );
        talk(t);
        assert_eq!(t.log(), ["asked Ok(33)"]);
        t.turns.pass(60_000);
        assert!(t.busy().is_none());
        t.turns.pass(1);
        assert_eq!(t.server(), "127.0.0.1:53");
    });
}

#[test]
fn pieces() {
    for one in [true, false] {
        bench::Bench::run(NAME, 1, |t| {
            t.query();
            let answers = [
                answer::Answer::part(1, 60, &[1]),
                answer::Answer::part(28, 60, &[2]),
            ]
            .concat();
            let answers = t.dns.sign(&answers);
            let size = if one { 1 } else { answers.len() };
            for piece in answers.chunks(size) {
                t.answer(piece);
            }
            let peers = "[10.0.0.1:443, [2001:db8::2]:443]+0 60s";
            assert!(t.log().pop().expect("news").starts_with(peers));
        });
    }
}

#[test]
fn life() {
    for (ttl, wait) in [(0, 1_000), (30, 30_000), (60, 60_000), (61, 60_000)] {
        bench::Bench::run(NAME, 1, |t| {
            t.good(ttl, &[1]);
            t.turns.pass(wait);
            assert!(t.busy().is_none(), "{ttl}");
            t.turns.pass(1);
            assert!(t.busy().is_some(), "{ttl}");
        });
    }
    bench::Bench::run(NAME, 1, |t| {
        t.serve(&[
            answer::Answer::part(1, 30, &[1]),
            answer::Answer::part(28, 10, &[1]),
        ]);
        t.turns.pass(10_001);
        assert!(t.busy().is_some(), "the shorter life counts");
    });
}

#[test]
fn order() {
    bench::Bench::run(NAME, 3, |t| {
        assert_eq!(t.server(), "127.0.0.1:53");
        t.refuse(REFUSED);
        assert_eq!(t.server(), "127.0.0.2:53");
        t.serve(&[answer::Answer::code(1, 2), answer::Answer::code(28, 2)]);
        assert_eq!(t.server(), "127.0.0.3:53");
        t.good(60, &[1]);
        let news = "[10.0.0.1:443]+0 60s Some([1, 0, 0])";
        assert_eq!(t.log(), [news]);
        t.turns.pass(60_001);
        assert_eq!(t.server(), "127.0.0.1:53", "the first comes first");
        let begin = t.turns.now;
        t.turns.sleep();
        assert_eq!(t.server(), "127.0.0.2:53", "it was too slow");
        t.turns.pass(7);
        t.good(60, &[1]);
        let took = t.turns.now - begin;
        assert!((507..1_010).contains(&took), "{took}");
        assert_eq!(t.turns.lab.work.host.took, took, "the whole lookup");
    });
}

#[test]
fn silent() {
    bench::Bench::run(NAME, 2, |t| {
        let begin = t.turns.now;
        while t.server() == "127.0.0.1:53" {
            t.turns.sleep();
        }
        let waited = t.turns.now - begin;
        assert!(
            (1_500..2_003).contains(&waited),
            "twice, then the next: {waited}"
        );
        t.good(60, &[1]);
        assert_eq!(t.log().len(), 1);
    });
}

#[test]
fn first() {
    bench::Bench::run(NAME, 1, |t| {
        t.ask();
        t.serve(&[answer::Answer::part(1, 60, &[1])]);
        t.turns.pass(50);
        assert!(t.log().is_empty(), "the other is a moment away");
        t.turns.pass(1);
        assert_eq!(t.log(), ["[10.0.0.1:443]+0 60s Some([1, 0, 0])"]);
        talk(t);
        assert_eq!(t.log(), ["asked Ok(33)"], "one kind is enough to begin");
        let begin = t.turns.now;
        t.wait();
        assert_eq!(t.log(), ["Stale(Late) None"], "the other is missed");
        let stale = "the name server does not answer, the addresses known so far stay in use";
        let server = "warn 127.0.0.1:53: the name server does not answer, 1 question was open";
        let name = format!("warn api.example: {stale}");
        assert_eq!(dope_test::Told::said(), [server, &name]);
        assert!(t.turns.now - begin < 3_000, "and asked for again soon");
        t.serve(&[
            answer::Answer::part(1, 60, &[1]),
            answer::Answer::part(28, 60, &[1]),
        ]);
        let both = "[10.0.0.1:443, [2001:db8::1]:443]+0 60s Some([1, 1, 0])";
        assert_eq!(t.log().pop().expect("news"), both);
        t.turns.pass(60_000);
        assert!(t.busy().is_none(), "nothing is missed any more");
        assert_eq!(
            dope_test::Told::said(),
            ["info api.example: resolved again"]
        );
    });
    bench::Bench::run(NAME, 2, |t| {
        t.serve(&[answer::Answer::part(28, 60, &[1])]);
        t.turns.pass(2_000);
        assert_eq!(t.server(), "127.0.0.2:53", "asked for in vain here");
        t.turns.pass(1);
        assert_eq!(t.log(), ["[[2001:db8::1]:443]+0 60s Some([1, 0, 0])"]);
    });
}

#[test]
fn kinds() {
    let both = "[10.0.0.1:443, [2001:db8::1]:443]";
    bench::Bench::run(NAME, 1, |t| {
        t.serve(&[
            answer::Answer::part(1, 60, &[1]),
            answer::Answer::part(28, 60, &[1]),
        ]);
        assert!(t.log().pop().expect("news").starts_with(both));
        t.turns.pass(60_001);
        t.serve(&[answer::Answer::part(28, 60, &[1])]);
        t.turns.pass(51);
        assert_eq!(t.log(), [format!("{both}+0 60s Some([0, 2, 0])")]);
        t.wait();
        assert_eq!(t.log(), ["Stale(Late) None"], "silence ends nothing");
        t.serve(&[
            answer::Answer::code(1, 2),
            answer::Answer::part(28, 60, &[2]),
        ]);
        let news = "[10.0.0.1:443, [2001:db8::2]:443]+0 60s Some([1, 1, 1])";
        assert_eq!(t.log(), [news, "Stale(Code(2)) None"], "nor does a fault");
        assert_eq!(dope_test::Told::said().len(), 2, "one state is told once");
        t.wait();
        t.serve(&[
            answer::Answer::part(1, 60, &[]),
            answer::Answer::part(28, 60, &[2]),
        ]);
        let news = "[[2001:db8::2]:443]+0 60s Some([0, 1, 1])";
        assert_eq!(t.log()[0], news, "an answer without an address does");
    });
}

#[test]
fn hour() {
    const HOUR: u64 = 3_600_000;
    bench::Bench::run(NAME, 1, |t| {
        t.serve(&[
            answer::Answer::part(1, 60, &[1]),
            answer::Answer::part(28, 60, &[1]),
        ]);
        t.log();
        let begin = t.turns.now;
        let alone = loop {
            if t.busy().is_none() {
                t.turns.sleep();
            } else if t.turns.now - begin < HOUR / 2 {
                t.serve(&[
                    answer::Answer::code(1, 2),
                    answer::Answer::part(28, 60, &[1]),
                ]);
            } else {
                t.refuse(REFUSED);
            }
            let news = t.log();
            if news.iter().any(|line| line.starts_with("[[2001")) {
                break t.turns.now - begin;
            }
            assert!(t.turns.now - begin < 2 * HOUR, "{news:?}");
        };
        assert!((60_000 + HOUR..60_002 + HOUR).contains(&alone), "{alone}");
    });
}

#[test]
fn next() {
    bench::Bench::run(NAME, 2, |t| {
        t.serve(&[
            answer::Answer::part(1, 60, &[1]),
            answer::Answer::code(28, 2),
        ]);
        assert_eq!(t.server(), "127.0.0.2:53", "for the kind that is missed");
        assert!(t.log().is_empty());
        t.query();
        assert_eq!(t.dns.kinds(), [28], "and for no other");
        let six = t.dns.sign(&answer::Answer::part(28, 60, &[1]));
        t.answer(&six);
        let both = "[10.0.0.1:443, [2001:db8::1]:443]+0 60s Some([2, 0, 0])";
        assert_eq!(t.log(), [both]);
        t.turns.pass(60_000);
        assert!(t.busy().is_none());
    });
}

#[test]
fn closed() {
    bench::Bench::run(NAME, 2, |t| {
        t.serve(&[answer::Answer::part(1, 60, &[1]), Vec::new()]);
        assert_eq!(t.server(), "127.0.0.2:53", "the end is no answer");
        t.turns.pass(51);
        assert_eq!(t.log(), ["[10.0.0.1:443]+0 60s Some([1, 0, 0])"]);
    });
    bench::Bench::run(NAME, 1, |t| {
        let four = answer::Answer::part(1, 60, &[1]);
        t.serve(&[four.clone(), four]);
        let news = "Stale(Wire(Flaw { at: 0, why: Id })) None";
        assert_eq!(t.log()[1..], [news], "one answer for each question");
    });
    bench::Bench::run(NAME, 2, |t| {
        t.serve(&[]);
        t.turns.pass(1_500);
        t.answer(&[0]);
        t.turns.pass(499);
        assert!(t.busy().is_none());
        t.turns.pass(2);
        assert_eq!(t.server(), "127.0.0.2:53", "a byte buys no time");
    });
}

#[test]
fn absent() {
    let denied = [answer::Answer::code(1, 3), answer::Answer::code(28, 3)];
    bench::Bench::run(NAME, 2, |t| {
        t.ask();
        t.serve(&denied);
        let gone = "Gone(Absent) Some([0, 0, 0])";
        assert_eq!(t.log(), [gone, "asked Err(Dns(Absent))"]);
        t.ask();
        assert_eq!(t.log(), ["asked Err(Dns(Absent))"], "nobody waits in vain");
        assert!(t.busy().is_none(), "not asked elsewhere");
        let absent = "there is no such name, it has no address now";
        assert_eq!(
            dope_test::Told::said(),
            [format!("error api.example: {absent}")]
        );
        t.wait();
        t.good(60, &[1]);
        assert_eq!(
            dope_test::Told::said(),
            ["info api.example: resolved again"]
        );
        t.ask();
        talk(t);
        assert_eq!(t.log().pop().expect("asked"), "asked Ok(33)");
        t.turns.pass(60_001);
        assert!(t.turns.contains(SITE, play::What::Recv), "the lane rests");
        t.serve(&denied);
        let gone = "Gone(Absent) Some([0, 0, 1])";
        assert_eq!(t.log()[0], gone, "old addresses end at once");
        assert!(
            !t.turns.contains(SITE, play::What::Recv),
            "and so do their lanes"
        );
    });
}

#[test]
fn sleeps() {
    bench::Bench::run(NAME, 1, |t| {
        let begin = t.turns.now;
        let mut dials = Vec::new();
        while t.turns.now - begin < 200_000 {
            if t.busy().is_none() {
                t.turns.sleep();
            } else {
                dials.push(t.turns.now - begin);
                t.refuse(REFUSED);
            }
        }
        let pauses: Vec<_> = dials.windows(2).map(|two| two[1] - two[0]).collect();
        assert!((500..=1_001).contains(&pauses[0]), "{pauses:?}");
        assert!(pauses.is_sorted(), "{pauses:?}");
        assert!(
            (15_000..=30_001).contains(pauses.last().expect("many")),
            "{pauses:?}"
        );
        assert!((20..40).contains(&pauses.len()), "{pauses:?}");
    });
    bench::Bench::run(NAME, 1, |t| {
        t.good(60, &[1]);
        let begin = t.turns.now;
        let mut naps = 0;
        while t.busy().is_none() {
            t.turns.sleep();
            naps += 1;
        }
        assert!((60_000..60_002).contains(&(t.turns.now - begin)));
        assert!(naps < 6, "{naps}");
    });
}

#[test]
fn again() {
    bench::Bench::run(NAME, 1, |t| {
        while t.turns.now < 60_000 || t.busy().is_none() {
            if t.busy().is_none() {
                t.turns.sleep();
            } else {
                t.refuse(REFUSED);
            }
        }
        t.good(60, &[1]);
        t.turns.pass(60_001);
        t.refuse(REFUSED);
        let begin = t.turns.now;
        t.wait();
        assert!(t.turns.now - begin <= 1_001, "an old outage is over");
    });
}

#[test]
fn stale() {
    const HOUR: u64 = 3_600_000;
    bench::Bench::run(NAME, 1, |t| {
        t.good(60, &[1]);
        let begin = t.turns.now;
        t.log();
        let mut news = Vec::new();
        while t.turns.now - begin < 60_000 + HOUR + 90_000 {
            if t.busy().is_none() {
                t.turns.sleep();
            } else {
                t.refuse(REFUSED);
            }
            let now = t.turns.now - begin;
            news.extend(t.log().into_iter().map(|line| (now, line)));
        }
        let end = news.iter().position(|(_, line)| line.starts_with("Gone"));
        let (old, over) = news.split_at(end.expect("the end"));
        assert!((120..260).contains(&old.len()), "{}", old.len());
        assert!(
            old.iter()
                .all(|(_, line)| line.starts_with("Stale(Native("))
        );
        assert!(old.iter().all(|(_, line)| line.ends_with(") None")));
        let (at, line) = &over[0];
        assert!((60_000 + HOUR..60_002 + HOUR).contains(at), "{at}");
        assert!(line.ends_with("Some([0, 0, 1])"), "{line}");
        t.ask();
        let asked = t.log();
        assert!(asked[0].starts_with("asked Err(Dns(Native("), "{asked:?}");
    });
    bench::Bench::run(NAME, 1, |t| {
        t.good(60, &[1]);
        t.turns.pass(60_001);
        t.refuse(REFUSED);
        t.log();
        t.ask();
        assert_eq!(t.turns.peer(SITE), "10.0.0.1:443", "the old one is used");
    });
}

#[test]
fn hint() {
    bench::Bench::run(NAME, 1, |t| {
        t.good(60, &[1]);
        t.log();
        t.ask();
        t.turns.come(SITE, Err(REFUSED));
        assert!(t.log()[0].starts_with("asked Err(Miss(Refused("));
        assert!(t.busy().is_none(), "not before the floor");
        t.turns.pass(1_000);
        assert!(t.busy().is_none());
        t.turns.pass(1);
        t.good(60, &[2]);
        let news = "[10.0.0.2:443]+0 60s Some([1, 0, 1])";
        assert_eq!(t.log(), [news]);
        t.ask();
        assert_eq!(t.turns.peer(SITE), "10.0.0.2:443");
        talk(t);
        assert_eq!(t.log(), ["asked Ok(33)"]);
        t.turns.pass(60_000);
        assert!(t.busy().is_none(), "one hint, one lookup");
    });
}

#[test]
fn moved() {
    bench::Bench::run(NAME, 1, |t| {
        t.good(0, &[1, 2]);
        t.ask();
        t.turns.come(SITE, Ok(()));
        t.turns.sent(SITE);
        t.turns.pass(1_001);
        t.log();
        t.good(60, &[2, 3]);
        let news = "[10.0.0.2:443, 10.0.0.3:443]+0 60s Some([1, 1, 1])";
        assert_eq!(t.log(), [news]);
        assert!(
            t.turns.contains(SITE, play::What::Recv),
            "its request is not lost"
        );
        t.turns.bytes(SITE, b"!");
        assert_eq!(t.log(), ["asked Ok(33)"]);
        assert!(
            !t.turns.contains(SITE, play::What::Recv),
            "then the lane leaves"
        );
        t.ask();
        assert_eq!(
            t.turns.peer(SITE),
            "10.0.0.2:443",
            "the first of the new ones"
        );
    });
}

#[test]
fn idle() {
    bench::Bench::run(NAME, 1, |t| {
        t.good(0, &[1]);
        t.ask();
        talk(t);
        t.turns.pass(1_001);
        t.query();
        assert!(t.turns.contains(SITE, play::What::Recv), "the lane rests");
        t.log();
        t.turns.lab.work.host.want();
        let answers = [
            answer::Answer::part(1, 60, &[2]),
            answer::Answer::part(28, 60, &[]),
        ];
        let answers = t.dns.sign(&answers.concat());
        t.answer(&answers);
        assert_eq!(t.log(), ["[10.0.0.2:443]+0 60s Some([1, 0, 1])"]);
        let row = (0..2).find(|row| t.turns.contains(bench::At::Site(*row), play::What::Connect));
        let row = row.expect("a new lane");
        assert_eq!(t.turns.peer(bench::At::Site(row)), "10.0.0.2:443");
        let old = bench::At::Site(1 - row);
        assert!(
            !t.turns.contains(old, play::What::Recv),
            "the old one has left"
        );
    });
}

#[test]
fn literal() {
    let targets = ["10.0.0.9:443", "[fe80::1%3]:80"];
    bench::Bench::run(&targets, 1, |t| {
        let news = [
            "[10.0.0.9:443]+0 18446744073709551615.999999999s Some([1, 0, 0])",
            "[[fe80::1%3]:80]+0 18446744073709551615.999999999s Some([1, 0, 0])",
        ];
        assert_eq!(t.log(), news);
        assert!(t.busy().is_none());
        t.ask();
        t.turns.come(SITE, Err(REFUSED));
        t.turns.pass(1 << 30);
        assert!(t.busy().is_none(), "there is nobody to ask");
        t.log();
        t.turns.pass(1 << 30);
        assert!(t.log().is_empty(), "said once");
    });
}

#[test]
fn many() {
    let names: Vec<_> = (0..40).map(|at| format!("host{at}.example:1")).collect();
    let names: Vec<_> = names.iter().map(|name| &name[..]).collect();
    bench::Bench::run(&names, 1, |t| {
        let mut asked = 0;
        while t.busy().is_some() {
            let mut answers = t.query();
            let mut at = 0;
            while at < answers.len() {
                let size = u16::from_be_bytes([answers[at], answers[at + 1]]);
                answers[at + 4..at + 6].copy_from_slice(&[0x81, 0x83]);
                at += 2 + usize::from(size);
                asked += 1;
            }
            for piece in answers.chunks(4_096) {
                t.answer(piece);
            }
        }
        assert_eq!(asked, 80);
        assert_eq!(t.log(), ["Gone(Absent) Some([0, 0, 0])"; 40]);
        let dials = t.turns.lab.net.log().into_iter();
        let dials = dials.filter(|what| *what == play::What::Connect).count();
        assert!(dials <= 2, "sixty-four questions share a connection");
    });
}

fn reply(dice: &mut dope_test::Dice) -> Vec<u8> {
    let lasts = [0; 3].map(|_| dice.roll(5) as u8);
    let lasts = &lasts[..dice.roll(4)];
    let ttl = dice.pick(&[0, 2, 60, 300]);
    let half = dice.pick(&[1, 28]);
    match dice.roll(6) {
        0 => Vec::new(),
        1 => answer::Answer::code(half, 1 + dice.roll(5) as u8),
        2 => [
            answer::Answer::part(1, ttl, lasts),
            answer::Answer::part(28, ttl, lasts),
        ]
        .concat(),
        _ => answer::Answer::part(half, ttl, lasts),
    }
}

fn event(t: &mut bench::Bench<'_, '_>, dice: &mut dope_test::Dice) {
    let rows = [
        bench::At::Dns(0),
        bench::At::Dns(1),
        bench::At::Site(0),
        bench::At::Site(1),
    ];
    let ops = [play::What::Connect, play::What::Send, play::What::Recv];
    let flying: Vec<_> = rows
        .iter()
        .flat_map(|at| ops.iter().map(move |what| (*at, *what)))
        .filter(|(at, what)| t.turns.contains(*at, *what))
        .collect();
    let roll = dice.roll(8);
    if roll < 2 || flying.is_empty() {
        let most = if roll == 0 { 400 } else { 20_000 };
        return t.turns.pass(1 + dice.roll(most) as u64);
    }
    if roll == 2 {
        return t.ask();
    }
    let (at, what) = dice.pick(&flying);
    match (what, at) {
        (play::What::Connect, _) => {
            let result = dice.pick(&[Ok(()), Ok(()), Err(REFUSED)]);
            t.turns.come(at, result);
        }
        (play::What::Send, bench::At::Dns(_)) => {
            t.query();
        }
        (play::What::Send, _) => {
            t.turns.sent(at);
        }
        (_, bench::At::Site(_)) => t.turns.bytes(at, dice.pick(&[&b"!"[..], b""])),
        (_, bench::At::Dns(_)) => {
            let answer = t.dns.sign(&reply(dice));
            t.turns.bytes(at, &answer);
        }
    }
}

#[test]
fn random() {
    let mut told = [0; 3];
    for seed in 1..=400 {
        let mut dice = dope_test::Dice(0x9E37_79B9_7F4A_7C15_u64.wrapping_mul(seed));
        let names = ["api.example:443", "api.example:80", "api.example:81"];
        let names = &names[..1 + dice.roll(names.len())];
        bench::Bench::run(names, 1 + dice.roll(3) as u8, |t| {
            for _ in 0..400 {
                event(t, &mut dice);
                for line in t.log() {
                    told[0] += u32::from(line.starts_with('['));
                    told[1] += u32::from(line.starts_with("Stale"));
                    told[2] += u32::from(line.starts_with("Gone"));
                }
                let rest = t.turns.rest.get();
                assert!(rest <= 60_001, "nobody looks again: {rest}");
            }
        });
    }
    assert!(told.iter().all(|count| *count > 1_000), "{told:?}");
}
