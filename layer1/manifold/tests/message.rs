use dope::{timer, wake};
use dope_manifold::{io, keep};
use dope_test::play;
use std::ops;

#[derive(Default)]
struct Head<const N: usize> {
    turns: usize,
    starts: usize,
    read: bool,
    push: bool,
    /// the first turn waits for the bell
    wait: bool,
}

const LIMIT: timer::Span = timer::Span::ms(30_000);

/// makes a work as a row does
fn make<'d, H, W: keep::Keep<'d, H>>(host: &mut H) -> W {
    W::make(host, &mut Default::default())
}

/// rings the bell of the row
fn rung<'d, H, W: keep::Keep<'d, H>>(work: &mut W, host: &mut H) {
    work.rung(None, host, &mut 0);
}

impl<'d, const N: usize> io::Protocol<'d> for Head<N> {
    type Host = ();
    type Hold = ();
    type Work = keep::Plain<Option<timer::Tick>>;
    type Load = &'d [u8];
    type Error = io::Why;
    const RX: usize = 1000;
    const TX: usize = 1;
    const DUPLEX: bool = false;
    const FIRST: bool = false;

    fn open(_: &mut (), _: &mut (), _: io::Origin) -> Self {
        Self::default()
    }

    fn turn<I: io::Io<'d, Peer = (), Load = Self::Load>>(
        &mut self,
        turn: dope_manifold::io::Turn<'_, 'd, Self, I>,
    ) -> Result<io::Answer<I>, Self::Error> {
        use std::mem::take;
        let dope_manifold::io::Turn { mut io, work, .. } = turn;
        self.turns += 1;
        assert!(self.turns <= 1000, "{} turns", self.turns);
        let begun = work.keep().0.get_or_insert_with(|| {
            self.starts += 1;
            io.now()
        });
        if take(&mut self.wait) {
            return Ok(io.wait());
        }
        if take(&mut self.push) {
            io.space().put(b"!").map_err(|stall| stall.why())?;
        } else if io.input().take(N).is_none() && self.read {
            return Ok(io.read().by(begun.after(LIMIT)));
        }
        Ok(io.rest().by(begun.after(LIMIT)))
    }

    fn late(&mut self, work: Option<&mut Self::Work>) -> ops::ControlFlow<()> {
        if work.is_some() {
            ops::ControlFlow::Continue(())
        } else {
            ops::ControlFlow::Break(())
        }
    }
}

fn parts(read: bool) {
    let bell = wake::Bell::new().expect("bell");
    let mut wire = play::Wire::new(bell.wake(0), 1000);
    let mut msg = (keep::Message::default(), make(&mut ()));
    let mut head = Head::<1000> {
        read,
        ..Head::default()
    };
    let due = wire.now.after(LIMIT);
    for i in 0..1000 {
        use dope_test::Clock;
        wire.now = Clock::tick(i);
        wire.land(b"x");
        let said = msg
            .0
            .run(&mut msg.1, &mut head, (&mut (), &mut ()), &mut wire.lend())
            .expect("part");
        assert_eq!(
            said.step(),
            if i == 999 {
                io::Step::Rest
            } else {
                io::Step::Read
            }
        );
        assert_eq!(said.due(), due);
    }
    assert_eq!((head.turns, head.starts), (1000, 1));
}

#[test]
fn pieces() {
    parts(false);
}

#[test]
fn read() {
    parts(true);
}

#[test]
fn pipeline() {
    let bell = wake::Bell::new().expect("bell");
    let mut wire = play::Wire::new(bell.wake(0), 5);
    wire.units = 3;
    wire.land(b"12345");
    let mut msg = (keep::Message::default(), make(&mut ()));
    let mut head = Head::<1>::default();
    let due = wire.now.after(LIMIT);
    let said = msg
        .0
        .run(&mut msg.1, &mut head, (&mut (), &mut ()), &mut wire.lend())
        .expect("four");
    assert_eq!(said.step(), io::Step::Again(io::Why::Spent));
    assert_eq!(said.due(), due);
    assert_eq!((wire.input.taken, head.starts), (4, 4));
    let last = msg
        .0
        .run(&mut msg.1, &mut head, (&mut (), &mut ()), &mut wire.lend())
        .expect("last");
    assert_eq!(last.step(), io::Step::Rest);
    assert_eq!((wire.input.taken, head.starts), (5, 5));
}

#[test]
fn forgot() {
    let bell = wake::Bell::new().expect("bell");
    let mut wire = play::Wire::new(bell.wake(0), 2);
    wire.land(b"ab");
    let mut msg = (keep::Message::default(), make(&mut ()));
    let mut head = Head::<1>::default();
    let said = msg
        .0
        .run(&mut msg.1, &mut head, (&mut (), &mut ()), &mut wire.lend())
        .expect("pair");
    assert_eq!(said.step(), io::Step::Rest);
    assert_eq!(head.starts, 2);
}

fn ring(bytes: &[u8], step: io::Step, taken: u32) {
    let bell = wake::Bell::new().expect("bell");
    let mut wire = play::Wire::new(bell.wake(0), 2);
    wire.land(bytes);
    wire.units = 0;
    let mut msg = (keep::Message::default(), make(&mut ()));
    let mut head = Head::<2> {
        push: true,
        wait: true,
        ..Head::default()
    };
    for step in [io::Step::Wait, step] {
        let said = msg
            .0
            .run(&mut msg.1, &mut head, (&mut (), &mut ()), &mut wire.lend())
            .expect("turn");
        assert_eq!(said.step(), step);
        rung(&mut msg.1, &mut ());
    }
    assert_eq!(wire.send(), b"!");
    assert_eq!(wire.input.taken, taken);
    assert_eq!((head.turns, head.starts), (3, 2));
}

#[test]
fn push() {
    ring(b"a", io::Step::Read, 0);
}

#[test]
fn both() {
    ring(b"ab", io::Step::Rest, 2);
}

#[test]
fn late() {
    let bell = wake::Bell::new().expect("bell");
    let mut wire = play::Wire::new(bell.wake(0), 2);
    let mut msg = (keep::Message::default(), make(&mut ()));
    let mut head = Head::<2> {
        read: true,
        ..Head::default()
    };
    assert!(msg.0.late(&mut msg.1, &mut head).is_break());
    wire.land(b"a");
    let said = msg
        .0
        .run(&mut msg.1, &mut head, (&mut (), &mut ()), &mut wire.lend())
        .expect("read");
    assert_eq!(said.step(), io::Step::Read);
    assert!(msg.0.late(&mut msg.1, &mut head).is_continue());
}
