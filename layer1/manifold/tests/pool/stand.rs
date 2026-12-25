use crate::{dial, far, link, pools, world};
use dope::timer;
use dope_manifold::{conn, desk, io};
use std::num;

const NOW: timer::Tick = dope_test::Clock::tick(0);

/// warm lanes to one cluster, whose peers share one health
enum Fleet {}

impl desk::Pool for Fleet {
    type Query = u8;
    type Reply = u8;
    type Fault = desk::Miss;
    type Pin = u8;
    type Own = ();
    const DEPTH: usize = 1;
    const ENDLESS: bool = false;
    const MOST: u32 = 1;
    const UP: usize = 16;
    const WARM: bool = true;
    const WHOLE: bool = true;
    const RETRY: desk::Retry = desk::Retry::new(timer::Span::ms(8000), timer::Span::ms(512_000))
        .within(timer::Span::ms(2000));
}

/// the same with one completion for each pass
enum Narrow {}

impl io::Pace for Narrow {
    const LAND: u32 = 1;
}

impl<'d> conn::Kind<'d> for Narrow {
    type Protocol = link::Link<Fleet>;
    type Intake = conn::Own<1>;
    type Pace = Self;
    type Door = desk::Dial<'d, Fleet>;
    const BESIDE: bool = false;
}

const _: () = {
    use dope_manifold::{
        conn::Conns,
        worker::{Wide, Zero},
    };
    assert!(<((), Conns<'_, Narrow, Zero>) as Wide>::LAND == 1);
};

fn law() -> desk::Retry {
    use dope_manifold::desk::Pool as _;
    Fleet::RETRY
}

/// sets the fixed count of a group, 0: as many as needed
fn hold<U: pools::Bytes>(t: &mut world::World<'_, '_, U>, group: usize, count: u32) {
    let own = &mut t.lab.work.host.desk;
    let group = own.group(group).expect("a group");
    group.hold(own, count);
    t.lab.calm();
}

/// rows with a connected lane
fn live<U: pools::Bytes>(t: &world::World<'_, '_, U>) -> Vec<u32> {
    let lines = (0..).zip(&t.lab.work.host.lines);
    let live = lines.filter(|(_, line)| line.book.peers.len() > line.book.ends.len());
    live.map(|(row, _)| row).collect()
}

/// the numbers of the lanes of a group, by row
fn numbers<U: pools::Bytes>(t: &mut world::World<'_, '_, U>, group: usize) -> Vec<Option<u32>> {
    let rows = live(t);
    for &row in &rows {
        let wake = t.lab.work.host.lines[row as usize].wake;
        wake.expect("a turn").wake();
    }
    t.lab.calm();
    let lines = rows.iter().map(|&row| &t.lab.work.host.lines[row as usize]);
    let own = lines.filter(|line| line.serves == group);
    own.map(|line| line.number).collect()
}

fn ports<U: pools::Bytes>(t: &world::World<'_, '_, U>) -> Vec<u16> {
    dial::calls(t).into_iter().map(|call| call.1).collect()
}

/// fixed counts: each lane has the lowest free number and gives it back
#[test]
fn count() {
    world::held::<pools::Users>(&[3, 2, 1, 0], 71, |t| {
        use dope_manifold::desk::Pool as _;
        let calls = dial::calls(t);
        assert_eq!(calls.len(), 6);
        for &(row, _) in &calls {
            assert_eq!(dial::come(t, row), "");
        }
        assert_eq!(dial::calls(t), [], "there would be rows for more");
        assert_eq!(numbers(t, 0), [Some(0), Some(1), Some(2)]);
        assert_eq!(numbers(t, 1), [Some(0), Some(1)]);
        assert_eq!(numbers(t, 2), [Some(0)]);
        let mut first = calls.into_iter().filter(|call| call.1 == 1);
        let (middle, _) = first.nth(1).expect("the second lane of the first group");
        t.say(middle, &[far::bad()]);
        t.lab.calm();
        assert_eq!(numbers(t, 0), [Some(0), Some(2)]);
        let next = dial::due(pools::Users::RETRY, &dial::outage(0, 0, NOW), NOW);
        assert_eq!(dial::wait(t), next);
        assert_eq!(dial::calls(t), [(middle, 1)]);
        dial::come(t, middle);
        assert_eq!(numbers(t, 0), [Some(0), Some(1), Some(2)]);
    });
}

/// a group has 64 lanes at most
#[test]
fn all() {
    world::run::<pools::Users>(1, 65, |t| {
        t.aim(0, &[1]);
        hold(t, 0, u32::MAX);
        assert_eq!(ports(t), [1; 64]);
        for row in 0..64 {
            dial::come(t, row);
        }
        assert_eq!(ports(t), []);
        let all: Vec<_> = (0..64).map(Some).collect();
        assert_eq!(numbers(t, 0), all);
    });
}

/// a group of at most one lane: its successor waits for its end
#[test]
fn most() {
    world::run::<pools::Users>(2, 4, |t| {
        use crate::askers::Ask;
        for at in [0, 1] {
            let own = &mut t.lab.work.host.desk;
            let group = own.group(at).expect("a group");
            group.most(own, num::NonZeroU32::MIN);
            t.aim(at, &[1, 2]);
        }
        t.lab.calm();
        assert_eq!(ports(t), [], "only when somebody asks");
        for who in 0..9 {
            t.ask(who, 1);
        }
        t.lab.calm();
        assert_eq!(ports(t), [1], "one is allowed");
        let other = Ask {
            group: Some(1),
            ..Ask::from(2)
        };
        t.ask(9, other);
        t.lab.calm();
        assert_eq!(ports(t), [1, 1], "the other group has its own");
        assert_eq!(dial::come(t, 0), "0:1\n1:1\n2:1\n3:1\n");
        assert_eq!(dial::come(t, 1), "0:2\n");
        t.say(0, &[far::hello()]);
        t.lab.calm();
        assert_eq!(ports(t), [], "nine have asked, one lane is up");
        t.aim(0, &[3]);
        t.lab.calm();
        assert_eq!(ports(t), [], "the old one is not gone yet");
        t.say(0, &[0, 1, 2, 3].map(|number| far::done(number, b"", 1)));
        t.lab.calm();
        assert_eq!(ports(t), [3]);
    });
}

/// a lane whose peer takes no more ends with what it has, and its successor does not wait for that
#[test]
fn last() {
    world::run::<pools::Users>(1, 2, |t| {
        let own = &mut t.lab.work.host.desk;
        let group = own.group(0).expect("a group");
        group.most(own, num::NonZeroU32::MIN);
        t.aim(0, &[1]);
        t.ask(0, 1);
        t.lab.calm();
        assert_eq!(ports(t), [1]);
        assert_eq!(dial::come(t, 0), "0:1\n");
        t.say(0, &[far::hello(), far::last(), far::last()]);
        t.lab.calm();
        assert_eq!(ports(t), [], "nobody waits");
        t.ask(1, 2);
        t.lab.calm();
        assert_eq!(t.got(0), "", "it is asked no more");
        assert_eq!(ports(t), [1], "its number is free");
        assert_eq!(dial::come(t, 1), "0:2\n");
        assert_eq!(numbers(t, 0), [None, Some(0)]);
        assert!(t.lab.work.host.lines[0].book.ends.is_empty(), "it is asked");
        t.say(0, &[far::done(0, b"", 1)]);
        t.lab.calm();
        t.read(0, Ok(1), b"");
        assert_eq!(live(t), [1]);
        t.say(1, &[far::hello(), far::done(0, b"", 2), far::last()]);
        t.lab.calm();
        t.read(1, Ok(2), b"");
        assert_eq!(live(t), [], "one that has nothing ends at once");
        assert_eq!(ports(t), []);
    });
}

/// a new count takes the lanes that stand into account
#[test]
fn later() {
    world::run::<pools::Users>(1, 4, |t| {
        use crate::askers::Act;
        t.aim(0, &[1]);
        t.ask(0, 1);
        t.lab.calm();
        t.tell(0, Act::Quit);
        hold(t, 0, 1);
        assert_eq!(dial::calls(t), [(0, 1)], "one that is dialled counts");
        dial::come(t, 0);
        assert_eq!(numbers(t, 0), [Some(0)]);
        hold(t, 0, 3);
        assert_eq!(dial::calls(t), [(1, 1), (2, 1)]);
        dial::come(t, 1);
        dial::come(t, 2);
        assert_eq!(numbers(t, 0), [Some(0), Some(1), Some(2)]);
        assert_eq!(dial::calls(t), []);
        hold(t, 0, 1);
        assert_eq!(numbers(t, 0), [Some(0), None, None]);
        for row in 0..3 {
            t.say(row, &[far::hello()]);
        }
        t.lab.calm();
        dial::end(t, 1);
        assert_eq!(dial::calls(t), [], "one stands, one is asked for");
        hold(t, 0, 2);
        assert_eq!(numbers(t, 0), [Some(0), Some(1)]);
        assert_eq!(dial::calls(t), []);
        for who in [0, 1] {
            t.ask(who, 1);
        }
        t.lab.calm();
        t.aim(0, &[2]);
        hold(t, 0, 2);
        assert_eq!(dial::calls(t), [], "the old ones are not gone");
        for row in [2, 0] {
            t.say(row, &[far::done(0, b"", 1)]);
            t.lab.calm();
        }
        assert_eq!(ports(t), [2, 2]);
        for (row, _) in dial::calls(t) {
            dial::come(t, row);
            t.say(row, &[far::hello()]);
        }
        t.lab.calm();
        let mut both = numbers(t, 0);
        both.sort();
        assert_eq!(both, [Some(0), Some(1)]);
        hold(t, 0, 0);
        assert_eq!(numbers(t, 0), [None; 2]);
        for row in live(t) {
            dial::end(t, row);
        }
        assert_eq!(dial::calls(t), [], "and none is dialled again");
    });
}

/// shared health: the peers are tried in turn, with growing pauses
#[test]
fn whole() {
    world::run::<Fleet>(1, 2, |t| {
        t.aim(0, &[1, 2, 3, 4, 5, 6, 7, 8]);
        let away = dial::outage(0, 0, NOW);
        let mut begun = NOW;
        assert_eq!(dial::wait(t), NOW);
        for port in 1..=8 {
            assert_eq!(dial::calls(t), [(0, port)]);
            dial::refuse(t, 0);
            begun = dial::due(law(), &away, begun);
            assert_eq!(dial::wait(t), begun, "behind {port}");
        }
        assert_eq!(dial::calls(t), [(0, 1)]);
        assert_eq!(t.lab.calm(), away.limit(law()));
        dial::come(t, 0);
        assert_eq!(numbers(t, 0), [None], "nobody counts them");
        t.lab.now = dope_test::Clock::end(begun, timer::Span::ms(512_000));
        t.lab.calm();
        assert_eq!(dial::calls(t), [], "as long as it has said nothing");
        t.say(0, &[far::hello()]);
        assert_eq!(t.lab.calm(), timer::Span::ms(2000), "all is forgotten");
        assert_eq!(dial::calls(t), [(1, 1)], "where the other one is");
        dial::come(t, 1);
        t.say(1, &[far::hello(), far::quit()]);
        t.lab.calm();
        assert_eq!(dial::calls(t), [(1, 1)], "one that may go is no loss");
        dial::come(t, 1);
        t.say(1, &[far::hello()]);
        t.lab.calm();
        dial::end(t, 1);
        assert_eq!(dial::calls(t), [(1, 1)], "nor one that ends");
        dial::come(t, 1);
        t.say(1, &[far::hello()]);
        t.lab.calm();
        t.say(0, &[far::bad()]);
        t.lab.calm();
        assert_eq!(dial::calls(t), []);
        t.aim(0, &[9]);
        t.lab.calm();
        assert_eq!(dial::calls(t), [], "a new peer has the same health");
        let now = t.lab.now;
        let next = dial::due(law(), &dial::outage(0, 0, now), now);
        assert_eq!(dial::wait(t), next);
        assert_eq!(dial::calls(t)[0].1, 9);
    });
}

/// of two losses the later one sets the pause
#[test]
fn both() {
    world::run::<Fleet>(1, 2, |t| {
        t.aim(0, &[1, 2]);
        t.lab.calm();
        t.up(0);
        assert_eq!(dial::calls(t), [(1, 1)]);
        let now = dope_test::Clock::tick(1500);
        t.lab.now = now;
        t.say(0, &[far::bad()]);
        t.lab.calm();
        dial::refuse(t, 1);
        let next = dial::due(law(), &dial::outage(0, 0, now), now);
        assert_eq!(dial::wait(t), next);
    });
}

/// shared health: one refusal fails the question, even if it took longer than the pause
#[test]
fn denied() {
    world::run::<Fleet>(1, 1, |t| {
        t.lab.work.host.law.is_shy = true;
        t.aim(0, &[1, 2]);
        t.ask(0, 1);
        t.lab.calm();
        assert_eq!(dial::come(t, 0), "", "it has not greeted");
        t.lab.now = dope_test::Clock::tick(60_000);
        t.say(0, &[far::bad()]);
        t.lab.calm();
        t.read(0, Err(desk::Miss::Long), b"");
        assert_eq!(
            dial::calls(t),
            [(0, 2)],
            "a warm lane is dialled all the same"
        );
    });
}

/// lanes are spread over peers that serve alike
#[test]
fn round() {
    world::run::<pools::Posts>(1, 8, |t| {
        t.aim(0, &[1, 2, 3, 4, 5, 6, 7, 8]);
        t.lab.calm();
        assert_eq!(ports(t), [1, 2, 3, 4, 5, 6, 7, 8]);
    });
}

/// a lane asks to close: the answers
fn quits<U: pools::Bytes>(t: &mut world::World<'_, '_, U>, row: u32) -> Vec<bool> {
    use std::mem::take;
    t.say(row, &[far::quit()]);
    t.lab.calm();
    take(&mut t.lab.work.host.lines[row as usize].book.quits)
}

/// one lane may close at a time, the next only when its successor is up
#[test]
fn quit() {
    world::held::<pools::Posts>(&[3], 3, |t| {
        t.up(0);
        assert_eq!(quits(t, 0), [false], "the only one");
        t.up(1);
        t.up(2);
        assert_eq!(quits(t, 0), [true]);
        assert_eq!(dial::calls(t), [(0, 1)], "at once");
        assert_eq!(quits(t, 1), [false]);
        assert_eq!(quits(t, 2), [false]);
        dial::come(t, 0);
        assert_eq!(quits(t, 2), [false], "the new one is not up yet");
        t.say(0, &[far::hello()]);
        assert_eq!(quits(t, 1), [true]);
    });
}

/// a slow connect is given up after the limit, the next one has a jittered limit
#[test]
fn within() {
    use dope_test::Told;
    Told::said();
    world::held::<Fleet>(&[1, 1, 1], 1, |t| {
        use dope_test::play::What;
        let few = "warn 3 lanes requested for 1 rows";
        assert_eq!(Told::said(), [few]);
        assert_eq!(dial::calls(t), [(0, 1)]);
        let limit = t.lab.calm();
        assert_eq!(limit, timer::Span::ms(2000));
        t.lab.now = dope_test::Clock::end(NOW, limit);
        t.lab.pass();
        assert_eq!(dial::calls(t), []);
        assert!(t.lab.net.log().contains(&What::Reset));
        let away = dial::outage(0, 0, NOW);
        let next = dial::due(law(), &away, NOW);
        let rest = t.lab.pass();
        assert_eq!(dope_test::Clock::end(t.lab.now, rest), next);
        assert_eq!(dial::wait(t), next);
        assert_eq!(dial::calls(t), [(0, 1)]);
        assert_eq!(t.lab.calm(), away.limit(law()));
        dial::come(t, 0);
        assert!(t.peer(0).is_flying(What::Recv));
        assert_eq!(numbers(t, 0), [Some(0)]);
    });
}
