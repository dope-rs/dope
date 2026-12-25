use dope_manifold::io::layer;
use dope_sys::socket::addr;

const UNKNOWN: &str = "the peer does not know the name we ask for";
const EXPIRED: &str = "the peer says that our certificate has expired";

fn from(ip: &str) -> Option<addr::Internet> {
    use std::net::SocketAddr;
    let ip = ip.parse().expect("an address");
    Some((&SocketAddr::new(ip, 4433)).into())
}

fn fault(why: &'static str) -> layer::Why {
    layer::Why::Fault(why.into())
}

/// guests who do not get in at these milliseconds, and the lines behind each
fn told(guests: &[(u64, Option<addr::Internet>, layer::Why)]) -> Vec<Vec<String>> {
    use dope_manifold::io::layer::Missed;
    use dope_test::Clock;
    let mut missed = Missed::new("TLS");
    let begun = Clock::up(1_000);
    let lines = guests.iter().map(|&(at, from, why)| {
        use dope::timer::Span;
        use dope_test::Told;
        let now = Clock::end(begun, Span::ms(at));
        missed.add::<Told>(from, why, now);
        Told::said()
    });
    lines.collect()
}

#[test]
fn minute() {
    let one = from("192.0.2.7");
    let two = from("192.0.2.8");
    let lines = told(&[
        (0, one, fault(EXPIRED)),
        (1, one, fault(EXPIRED)),
        (59_999, two, fault(UNKNOWN)),
        (60_001, one, fault(EXPIRED)),
        (60_002, two, fault(EXPIRED)),
        (500_000, two, fault(EXPIRED)),
        (900_000, two, fault(EXPIRED)),
    ]);
    let first = format!("warn TLS: a guest did not get in, from 192.0.2.7: {EXPIRED}");
    let next =
        format!("warn TLS: 3 more guests did not get in, the last from 192.0.2.7: {EXPIRED}");
    let late =
        format!("warn TLS: 2 more guests did not get in, the last from 192.0.2.8: {EXPIRED}");
    let alone = format!("warn TLS: a guest did not get in, from 192.0.2.8: {EXPIRED}");
    let none = Vec::new();
    assert_eq!(
        lines,
        [
            vec![first],
            none.clone(),
            none.clone(),
            vec![next],
            none,
            vec![late],
            vec![alone]
        ]
    );
}

/// a reason stays before those whose time ran out, with the address that belongs to it
#[test]
fn reason() {
    let [one, two, three] = ["192.0.2.7", "192.0.2.8", "192.0.2.9"].map(from);
    let lines = told(&[
        (0, one, layer::Why::Late),
        (1, two, fault(UNKNOWN)),
        (2, three, layer::Why::Late),
        (70_000, one, layer::Why::Late),
        (140_000, one, layer::Why::Late),
    ]);
    let silent =
        "warn TLS: a guest did not get in, from 192.0.2.7: its handshake did not end in time";
    let more =
        format!("warn TLS: 3 more guests did not get in, the last from 192.0.2.8: {UNKNOWN}");
    assert_eq!(
        [&lines[0], &lines[3], &lines[4]],
        [&[silent.to_owned()][..], &[more], &[silent.to_owned()]]
    );
    assert_eq!([&lines[1], &lines[2]], [&[""; 0]; 2]);
}

/// that there is no room is a reason like others, and the last reason stays
#[test]
fn full() {
    let one = from("192.0.2.7");
    let lines = told(&[
        (0, one, layer::Why::Full(64)),
        (1, one, fault(EXPIRED)),
        (2, one, layer::Why::Full(1)),
        (60_001, one, layer::Why::Late),
    ]);
    let first = "warn TLS: a guest did not get in, from 192.0.2.7: all 64 connections are taken";
    let next = "warn TLS: 3 more guests did not get in, the last from 192.0.2.7: the only connection is taken";
    assert_eq!(lines, [&[first][..], &[], &[], &[next]]);
}

#[test]
fn place() {
    let lines = told(&[
        (0, from("::ffff:192.0.2.7"), fault(EXPIRED)),
        (60_001, from("2001:db8::7"), fault(EXPIRED)),
        (120_002, None, fault(EXPIRED)),
    ]);
    let places = ["192.0.2.7", "2001:db8::7", "this host"];
    let want = places.map(|place| {
        vec![format!(
            "warn TLS: a guest did not get in, from {place}: {EXPIRED}"
        )]
    });
    assert_eq!(lines, want);
}
