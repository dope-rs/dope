use crate::{askers, far, pools, world};
use dope::{timer, wake};
use dope_manifold::{chore, desk, keep};
use std::{cell, convert, marker, ops, rc};

/// a question whose bytes are not complete
fn open(query: u8, note: Option<&'static [u8]>) -> askers::Ask {
    askers::Ask {
        query,
        note,
        is_open: true,
        ..Default::default()
    }
}

/// more bytes for a running question: room comes with the lane, and as it takes them
#[test]
fn feed() {
    world::run::<pools::Users>(1, 1, |t| {
        t.stand(1);
        t.lab.work.host.law.most = 0;
        t.ask(0, open(0, Some(b"ab")));
        t.ask(1, open(1, None));
        t.ask(2, open(2, None));
        t.tell(0, askers::Act::Feed(b"c"));
        t.pass();
        assert_eq!(t.note(0).fed, [false], "no lane has begun");
        assert_eq!(t.got(0), "0:0+\n1:1+\n2:2+\n");
        assert_eq!(t.rung(), [0], "only that one had more to write");
        t.tell(0, askers::Act::Feed(b"cd"));
        t.pass();
        assert!(t.is_called(0));
        t.tell(0, askers::Act::Feed(b"ef"));
        t.tell(1, askers::Act::Feed(b"x"));
        t.tell(2, askers::Act::Feed(b"y"));
        t.pass();
        assert_eq!(t.order(0, 0).bytes(), b"abcdef");
        t.order(0, 0).taken(3);
        t.pass();
        assert_eq!(t.rung(), [0]);
        t.tell(0, askers::Act::Feed(b"ghijklmnop"));
        t.tell(0, askers::Act::Feed(b"q"));
        t.pass();
        assert_eq!(t.note(0).fed, [false, true, true, true, false]);
        assert_eq!(t.order(0, 0).bytes(), b"defghijklmnop");
        t.order(0, 0).taken(13);
        t.order(0, 1).taken(1);
        t.pass();
        assert_eq!(t.rung(), [0, 1]);
        t.tell(0, askers::Act::Feed(b"q"));
        t.tell(0, askers::Act::Feed(b"rs"));
        t.pass();
        assert_eq!(t.order(0, 0).bytes(), b"qrs");
        assert_eq!(t.order(0, 2).bytes(), b"y", "each has its own bytes");
    });
}

/// no more bytes for an order that failed or was left
#[test]
fn shut() {
    world::run::<pools::Users>(1, 1, |t| {
        use crate::far::again;
        t.stand(1);
        t.ask(0, open(0, None));
        t.ask(1, open(1, None));
        t.pass();
        assert_eq!(t.got(0), "0:0+\n1:1+\n");
        t.tell(0, askers::Act::Feed(b"q"));
        t.pass();
        t.order(0, 0).taken(1);
        t.say(0, &[again(0)]);
        t.pass();
        t.tell(0, askers::Act::Fin);
        t.tell(0, askers::Act::Feed(b"t"));
        t.pass();
        assert!(!t.is_called(0));
        assert_eq!(t.note(0).fed, [true, false]);
        t.read(0, Err(desk::Miss::Lost), b"");
        t.tell(1, askers::Act::Quit);
        t.tell(1, askers::Act::Feed(b"z"));
        t.pass();
        assert_eq!(t.note(1).fed, [false]);
        assert_eq!(
            t.order(0, 1).credit(),
            u32::MAX,
            "nobody counts them any more"
        );
    });
}

/// the end of a question calls the lane once, and is seen when all bytes are taken
#[test]
fn fin() {
    world::run::<pools::Users>(1, 1, |t| {
        t.stand(1);
        t.ask(0, open(0, None));
        t.tell(0, askers::Act::Fin);
        t.tell(0, askers::Act::Feed(b"x"));
        t.ask(1, open(1, None));
        t.pass();
        assert_eq!(t.note(0).fed, [false]);
        assert_eq!(t.got(0), "0:0\n1:1+\n");
        assert!(t.order(0, 0).is_fin());
        t.tell(1, askers::Act::Feed(b"xy"));
        t.pass();
        assert!(t.is_called(0));
        t.pass();
        t.tell(1, askers::Act::Fin);
        t.pass();
        assert!(t.is_called(0));
        t.pass();
        t.tell(1, askers::Act::Fin);
        t.tell(1, askers::Act::Feed(b"z"));
        t.pass();
        assert!(!t.is_called(0), "it had ended already");
        assert_eq!(t.note(1).fed, [true, false]);
        t.order(0, 1).taken(1);
        assert!(!t.order(0, 1).is_fin());
        t.order(0, 1).taken(1);
        assert!(t.order(0, 1).is_fin());
        t.ask(2, open(2, None));
        t.pass();
        assert_eq!(t.got(0), "2:2+\n");
        t.tell(2, askers::Act::Feed(b"z"));
        t.pass();
        t.order(0, 2).taken(1);
        assert!(!t.order(0, 2).is_fin(), "all is out, and more may come");
        t.tell(2, askers::Act::Fin);
        t.pass();
        assert!(t.order(0, 2).is_fin());
    });
}

/// the end of an answer rings once, and is seen when all bytes are read
#[test]
fn down() {
    world::run::<pools::Users>(1, 1, |t| {
        use crate::far::part;
        t.stand(1);
        t.ask(0, open(0, None));
        t.ask(1, open(1, None));
        t.pass();
        assert_eq!(t.got(0), "0:0+\n1:1+\n");
        t.order(0, 0).fin();
        t.pass();
        assert_eq!(t.rung(), [0]);
        t.order(0, 0).fin();
        t.pass();
        assert_eq!(t.rung(), []);
        t.say(0, &[far::done(0, b"", 0)]);
        t.pass();
        t.read(0, Ok(0), b"");
        t.say(0, &[part(1, b"12")]);
        t.pass();
        t.say(0, &[part(1, b"3")]);
        t.pass();
        t.order(0, 1).fin();
        t.say(0, &[part(1, b"4")]);
        t.pass();
        assert_eq!(t.lab.work.host.lines[0].book.stops, 1, "nothing may follow");
        for (count, bytes, is_fin) in [(0, &b""[..], false), (2, b"12", false), (1, b"3", true)] {
            use crate::askers::Seen;
            assert_eq!(t.take(1, count), bytes);
            assert_eq!(t.look(1), Seen::Busy);
            assert_eq!(t.note(1).state.is_fin, is_fin);
        }
        let host = &mut t.lab.work.host;
        host.tag(0, 1).done(&mut host.desk, 1);
        t.read(1, Ok(1), b"");
    });
}

/// the count of writers
const MANY: u32 = 300;

/// notes of a kilobyte
enum Long {}

impl desk::Pool for Long {
    type Query = u8;
    type Reply = u8;
    type Fault = desk::Miss;
    type Pin = u8;
    type Own = ();
    const DEPTH: usize = 4;
    const ENDLESS: bool = false;
    const MOST: u32 = 0;
    const UP: usize = 1024;
    const RETRY: desk::Retry = desk::Retry::new(timer::Span::ms(200), timer::Span::ms(5000));
    const WARM: bool = false;
}

const TEXT: [u8; 1050] = {
    let mut text = [0; 1050];
    let mut at = 0;
    while at < text.len() {
        text[at] = b'a' + (at % 26) as u8;
        at += 1;
    }
    text
};

/// the note of a writer: nearly full size for the first hundred, else up to 16 bytes
fn text<U: desk::Pool>(at: u32) -> &'static [u8] {
    let at = at as usize;
    let size = if at < 100 {
        U::UP - at % 16
    } else {
        1 + at % 16
    };
    &TEXT[at % 26..][..size]
}

/// the same notes as they appear on the wire
fn lines<U: desk::Pool>(numbers: impl Iterator<Item = usize>, all: ops::Range<u32>) -> String {
    let lines = numbers.zip(all).map(|(number, at)| {
        let text = str::from_utf8(text::<U>(at)).expect("text");
        format!("{number}:{} {text}\n", at % 100)
    });
    lines.collect()
}

/// shared by the writers and their test
#[derive(Default)]
struct Pen<'d> {
    wake: Option<wake::Wake<'d>>,
    /// the next writers, and their group
    next: ops::Range<u32>,
    group: usize,
    /// allocations of the last round
    allocs: usize,
    /// bytes allocated and not freed, over all rounds
    held: isize,
}

/// writes a note for each row of `next`, and ends the answers
struct Writers<'d, U>(rc::Rc<cell::RefCell<Pen<'d>>>, marker::PhantomData<fn(U)>);

impl<'d, U: pools::Bytes> chore::Chore<'d> for Writers<'d, U> {
    type Host = world::Host<'d, U>;
    type Work = keep::Table<desk::Wait<'d, U>, MANY>;
    type Out = convert::Infallible;

    fn turn(
        &mut self,
        rows: &mut Self::Work,
        host: &mut Self::Host,
        _: timer::Tick,
        wake: wake::Wake<'d>,
    ) -> ops::ControlFlow<Self::Out, timer::Due> {
        use dope_manifold::desk::Look;
        use dope_test::alloc::Span;
        use std::mem::take;
        while rows.open(host, timer::Due::NONE).is_some() {}
        while let Some(row) = rows.ready() {
            if let Look::Done(_, busy) = row.own.look(&host.desk) {
                busy.end();
            }
        }
        let mut pen = self.0.borrow_mut();
        pen.wake = Some(wake);
        let desk = &mut host.desk;
        let group = desk.group(pen.group).expect("a group");
        let span = Span::begin();
        for at in take(&mut pen.next) {
            let row = rows.at(at).expect("a row");
            let wake = row.wake(wake);
            let Look::Idle(idle) = row.own.look(desk) else {
                panic!("one question at a time")
            };
            let mut note = idle.at(group).note(desk);
            assert!(note.space().put(text::<U>(at)).is_ok());
            note.ask(wake, (at % 100) as u8);
        }
        let cost = span.finish();
        pen.allocs = cost.allocs;
        pen.held += cost.bytes as isize - cost.released as isize;
        ops::ControlFlow::Continue(timer::Due::NONE)
    }
}

/// the writers in front of a worker
struct Press<'d, U: pools::Bytes> {
    front: chore::Chores<'d, Writers<'d, U>>,
    pen: rc::Rc<cell::RefCell<Pen<'d>>>,
}

impl<'d, U: pools::Bytes> Press<'d, U> {
    fn new(t: &mut world::World<'_, 'd, U>) -> Self {
        let pen = rc::Rc::default();
        let writers = Writers(rc::Rc::clone(&pen), marker::PhantomData);
        let front = chore::Chores::new(writers, &mut t.lab.work.host);
        Self { front, pen }
    }

    /// one pass in which all of `next` write: its allocations
    fn write(
        &mut self,
        t: &mut world::World<'_, 'd, U>,
        group: usize,
        next: ops::Range<u32>,
    ) -> usize {
        let mut pen = self.pen.borrow_mut();
        (pen.group, pen.next) = (group, next);
        if let Some(wake) = pen.wake {
            wake.wake();
        }
        drop(pen);
        t.lab.step(&mut self.front);
        self.pen.borrow().allocs
    }
}

/// notes written before the first lane is up arrive intact, and their pages are reused
#[test]
fn wait() {
    world::run::<pools::Users>(1, 1, |t| {
        t.lab.work.host.law.is_echo = true;
        let mut all = Press::new(t);
        all.write(t, 0, 0..MANY);
        t.stand(1);
        assert_eq!(t.got(0), lines::<pools::Users>((0..4).cycle(), 0..MANY));
        for round in 1..4 {
            assert_eq!(all.write(t, 0, 0..MANY), 0, "round {round}");
            assert_eq!(t.got(0), lines::<pools::Users>((0..4).cycle(), 0..MANY));
        }
    });
}

/// notes spread over many pages are repacked: no byte is lost and memory stays bounded
#[test]
fn behind() {
    use dope_manifold::desk::Pool as _;
    world::run::<Long>(2, 2, |t| {
        t.stand(1);
        t.ask(0, open(7, None));
        t.pass();
        assert_eq!(t.got(0), "0:7+\n");
        t.lab.work.host.law.is_echo = true;
        let mut all = Press::new(t);
        for round in 0..300 {
            if round % 150 == 0 {
                t.tell(0, askers::Act::Feed(b"word by word, "));
            }
            if round < 40 {
                all.write(t, 1, 100 + round..101 + round);
            }
            let allocs = all.write(t, 0, 10..13);
            assert!(round < 100 || allocs == 0, "round {round}");
            assert_eq!(t.got(0), lines::<Long>((1..4).cycle(), 10..13));
            let held = all.pen.borrow().held;
            assert!(held < 12 * 2 * Long::UP as isize, "{held} in round {round}");
        }
        t.aim(1, &[2]);
        t.pass();
        t.up(1);
        assert_eq!(t.got(1), lines::<Long>((0..4).cycle(), 100..140));
        assert_eq!(t.order(0, 0).bytes(), b"word by word, word by word, ");
    });
}

/// an asker leaves with half of its question taken: the lane gets the rest, the page is reused
#[test]
fn half() {
    world::run::<pools::Users>(1, 1, |t| {
        t.stand(1);
        let mut all = Press::new(t);
        for round in 0..100 {
            t.lab.work.host.law.most = 3;
            t.ask(0, open(7, Some(b"0123456789abcdef")));
            t.pass();
            let number = (6 * round) % 4;
            assert_eq!(t.got(0), format!("{number}:7 012+\n"));
            t.tell(0, askers::Act::Quit);
            t.pass();
            let mut order = t.order(0, number);
            assert!(order.is_left() && !order.is_fin());
            assert_eq!(order.bytes(), b"3456789abcdef");
            order.taken(3);
            assert_eq!(order.bytes(), b"6789abcdef");
            order.taken(10);
            assert!(order.is_fin());
            t.say(0, &[far::done(number as u8, b"", 0)]);
            t.pass();
            t.lab.work.host.law.most = usize::MAX;
            t.lab.work.host.law.is_echo = true;
            let allocs = all.write(t, 0, 0..5);
            assert!(round == 0 || allocs == 0, "round {round}");
            let numbers = (0..4).cycle().skip(number + 1);
            assert_eq!(t.got(0), lines::<pools::Users>(numbers, 0..5));
            t.lab.work.host.law.is_echo = false;
        }
    });
}
