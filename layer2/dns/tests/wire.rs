pub mod common;

use common::{answer, bench};

const EDGE: &[u8] = b"\x04edge\xc0\x10";
const LAST: &[u8] = b"\x04LAST\x07example\0";

fn ask(t: &mut bench::Bench<'_, '_>, four: &[u8], six: &[u8]) -> Vec<String> {
    t.serve(&[[four, six].concat()]);
    let mut news = t.log();
    while news.is_empty() {
        t.turns.sleep();
        news = t.log();
    }
    t.turns.pass(300_001);
    let text = |news: &String| {
        let end = news.rfind(" Some(").or(news.rfind(" None"));
        news[..end.expect("change")].to_owned()
    };
    news.iter().map(text).collect()
}

fn half(t: &mut bench::Bench<'_, '_>, reply: &answer::Answer) -> String {
    let news = ask(t, &reply.frame(), &answer::Answer::part(28, 60, &[]));
    news[0].replace("Stale", "Gone")
}

fn found(lasts: impl IntoIterator<Item = u8>, over: u16, ttl: u32) -> String {
    use std::time::Duration;
    let peers: Vec<_> = lasts
        .into_iter()
        .map(|last| format!("10.0.0.{last}:443"))
        .collect();
    let ttl = Duration::from_secs(ttl.into());
    format!("[{}]+{over} {ttl:?}", peers.join(", "))
}

fn flaw(at: usize, why: &str) -> String {
    format!("Gone(Wire(Flaw {{ at: {at}, why: {why} }}))")
}

fn play(test: impl FnOnce(&mut bench::Bench<'_, '_>)) {
    bench::Bench::run(&["api.example:443"], 1, test);
}

#[test]
fn queries() {
    let label = "a".repeat(63);
    let most = [&label[..]; 4].join(".");
    for name in (1..=253).map(|n| &most[..n]).filter(|s| !s.ends_with('.')) {
        let mut bytes = Vec::new();
        for (tag, kind) in [(0, 1), (1, 28)] {
            bytes.extend((18 + name.len() as u16).to_be_bytes());
            bytes.extend([0, tag, 1, 0, 0, 1, 0, 0, 0, 0, 0, 0]);
            for label in name.split('.') {
                bytes.push(label.len() as u8);
                bytes.extend(label.bytes());
            }
            bytes.extend([0, 0, kind, 0, 1]);
        }
        bench::Bench::run(&[&format!("{name}:443")], 1, |t| {
            assert_eq!(t.query(), bytes);
        });
    }
}

#[test]
fn order() {
    play(|t| {
        let direct = answer::Answer::new(1)
            .four(answer::SELF, 60, 1)
            .four(answer::SELF, 50, 2);
        assert_eq!(half(t, &direct), found([1, 2], 0, 50));
        for mut turn in 0..24 {
            let mut left = vec![0, 1, 2, 3];
            let mut reply = answer::Answer::new(1);
            while !left.is_empty() {
                let at = turn % left.len();
                turn /= left.len();
                reply = match left.remove(at) {
                    0 => reply.alias(answer::SELF, 90, EDGE),
                    1 => reply.alias(b"\x04edge\x07EXAMPLE\0", 30, LAST),
                    2 => reply.four(b"\x04last\xc0\x10", 70, 9),
                    _ => reply.four(answer::SELF, 5, 66),
                };
            }
            assert_eq!(half(t, &reply), found([9], 0, 30), "{:?}", reply.bytes);
        }
    });
}

#[test]
fn limits() {
    play(|t| {
        let reply = (0..40).fold(answer::Answer::new(1), |reply, last| {
            reply.four(answer::SELF, 60, last / 2)
        });
        assert_eq!(half(t, &reply), found(0..16, 8, 60));
        let zero = answer::Answer::new(1).four(answer::SELF, 1 << 31, 1);
        assert_eq!(half(t, &zero), found([1], 0, 0));
        let chain = (b'a'..b'p').fold(
            answer::Answer::new(1).alias(answer::SELF, 60, b"\x01a\0"),
            |chain, step| chain.alias(&[1, step, 0], 60, &[1, step + 1, 0]),
        );
        let end = chain.clone().four(b"\x01p\0", 60, 1);
        assert_eq!(half(t, &end), found([1], 0, 60));
        let label = [&b"\x3f"[..], &[b'a'; 63]].concat();
        let long = [&label.repeat(5)[..], b"\0"].concat();
        let long = answer::Answer::new(1)
            .alias(answer::SELF, 60, &long)
            .four(b"\xc0\x29", 60, 1);
        assert_eq!(half(t, &long), flaw(41 + 3 * 64, "Name"));
        let over = chain
            .alias(b"\x01p\0", 60, b"\x01q\0")
            .four(b"\x01q\0", 60, 1);
        assert_eq!(half(t, &over), flaw(29, "Chain"));
        let (four, six) = ((0..16).collect::<Vec<_>>(), [1, 2, 3]);
        let news = ask(
            t,
            &answer::Answer::part(1, 60, &four),
            &answer::Answer::part(28, 50, &six),
        );
        assert!(news[0].ends_with("10.0.0.15:443]+3 50s"), "{news:?}");
    });
}

/// a name of `count` pointers, each to the one before
fn jumps(count: usize) -> answer::Answer {
    let from = answer::Answer::new(1).bytes.len() + 12;
    let place = |at: usize| (0xc000 | at as u16).to_be_bytes();
    let mut data = answer::SELF.to_vec();
    for at in 0..count - 2 {
        data.extend(place(from + 2 * at));
    }
    let last = place(from + data.len() - 2);
    answer::Answer::new(1)
        .add(answer::SELF, [16, 1], 60, &data)
        .four(&last, 60, 1)
}

#[test]
fn pointers() {
    play(|t| {
        assert_eq!(half(t, &jumps(16)), found([1], 0, 60));
        for count in [17, 8_000] {
            let at = 41 + 2 * (count - 17);
            assert_eq!(half(t, &jumps(count)), flaw(at, "Pointer"));
        }
    });
}

#[test]
fn faults() {
    let good = answer::Answer::new(1).four(answer::SELF, 60, 1);
    let empty = || String::from("Gone(Empty)");
    play(|t| {
        for (reply, want) in [
            (good.clone().set(1, 2), flaw(0, "Id")),
            (good.clone().set(2, 0), flaw(2, "Flags")),
            (good.clone().set(2, 0x82), flaw(2, "Flags")),
            (good.clone().set(3, 3), String::from("Gone(Absent)")),
            (good.clone().set(3, 2), String::from("Gone(Code(2))")),
            (good.clone().set(5, 0), flaw(12, "Echo")),
            (good.clone().set(13, b'b'), flaw(12, "Echo")),
            (good.clone().set(26, 28), flaw(12, "Echo")),
            (good.clone().set(40, 3), flaw(41, "Data")),
            (good.clone().set(40, 5), flaw(41, "Short")),
            (answer::Answer::new(1), empty()),
            (answer::Answer::new(1).six(answer::SELF, 60, 1), empty()),
            (answer::Answer::new(1).four(b"\x03www\0", 60, 1), empty()),
            (
                answer::Answer::new(1).add(answer::SELF, [1, 3], 60, &[1; 4]),
                empty(),
            ),
            (
                answer::Answer::new(1).add(answer::SELF, [1, 1], 60, &[1; 5]),
                flaw(41, "Data"),
            ),
            (
                answer::Answer::new(1).four(b"\x40", 60, 1),
                flaw(29, "Label"),
            ),
            (
                answer::Answer::new(1)
                    .alias(answer::SELF, 60, b"\xbf")
                    .four(answer::SELF, 60, 1),
                flaw(41, "Label"),
            ),
            (
                answer::Answer::new(1).four(b"\xc0\x1d", 60, 1),
                flaw(29, "Pointer"),
            ),
            (
                answer::Answer::new(1).four(b"\xc0\x2d", 60, 1).four(
                    b"\x03api\x07example\0",
                    60,
                    2,
                ),
                flaw(29, "Pointer"),
            ),
            (
                answer::Answer::new(1).alias(answer::SELF, 60, answer::SELF),
                flaw(29, "Chain"),
            ),
            (good.set(7, 2), flaw(45, "Short")),
        ] {
            assert_eq!(half(t, &reply), want, "{:?}", reply.bytes);
        }
    });
}

#[test]
fn halves() {
    play(|t| {
        for (four, six, want) in [
            (3, 2, "Gone(Code(2))"),
            (2, 3, "Gone(Code(2))"),
            (3, 0, "Gone(Absent)"),
            (0, 3, "Gone(Empty)"),
            (5, 2, "Gone(Code(5))"),
        ] {
            assert_eq!(
                ask(
                    t,
                    &answer::Answer::code(1, four),
                    &answer::Answer::code(28, six)
                ),
                [want]
            );
        }
        let six = answer::Answer::part(28, 40, &[1]);
        let news = ask(t, &answer::Answer::code(1, 2), &six);
        assert_eq!(news, ["[[2001:db8::1]:443]+0 40s", "Stale(Code(2))"]);
        assert_eq!(
            ask(t, &answer::Answer::code(1, 5), &answer::Answer::code(28, 5)),
            ["Stale(Code(5))"]
        );
        assert_eq!(
            ask(t, &answer::Answer::code(1, 3), &answer::Answer::code(28, 5)),
            ["Stale(Code(5))"]
        );
        assert_eq!(
            ask(t, &answer::Answer::code(1, 3), &answer::Answer::code(28, 0)),
            ["Gone(Absent)"]
        );
    });
}

#[test]
fn broken() {
    let good = answer::Answer::new(1)
        .alias(answer::SELF, 90, EDGE)
        .alias(EDGE, 90, LAST)
        .four(b"\x04last\xc0\x10", 70, 9)
        .four(LAST, 70, 8);
    play(|t| {
        assert_eq!(half(t, &good), found([9, 8], 0, 70));
        for end in 0..good.bytes.len() {
            let bytes = good.bytes[..end].to_vec();
            let news = half(t, &answer::Answer { bytes });
            assert!(!news.starts_with('['), "{end}: {news}");
        }
        for at in 0..good.bytes.len() {
            for byte in 0..=255 {
                half(t, &good.clone().set(at, byte));
            }
        }
    });
}
