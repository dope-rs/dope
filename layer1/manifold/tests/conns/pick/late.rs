use crate::common;
use dope::{queue, wake};
use dope_manifold::{io, worker};
use dope_sys::ring;
use std::ops;

const DEPTH: [ring::Depth; 2] = [ring::Depth::fixed::<64>(); 2];

/// answers `l` with two pages, any other letter with itself after a bell; then waits at most 5 ms
struct Slow {
    owed: Vec<u8>,
    waits: bool,
}

impl<'d> io::Protocol<'d> for Slow {
    type Host = ();
    type Hold = ();
    type Work = ();
    type Load = &'d [u8];
    type Error = queue::Full;
    const RX: usize = 8;
    const TX: usize = 8;
    const DUPLEX: bool = true;
    const FIRST: bool = false;

    fn open(_: &mut (), _: &mut (), _: io::Origin) -> Self {
        Self {
            owed: Vec::new(),
            waits: false,
        }
    }

    /// waits again
    fn late(&mut self, _: Option<&mut ()>) -> ops::ControlFlow<()> {
        ops::ControlFlow::Continue(())
    }

    fn turn<'w, O: io::Out<'w, Self::Load>>(
        &mut self,
        io::Turn { io: wire, .. }: io::Turn<'_, 'w, 'd, Self, O>,
    ) -> Result<io::Pause, queue::Full> {
        use dope::timer::Span;
        if let Some(&mut [letter]) = wire.input.take(1) {
            self.owed = vec![letter; if letter == b'l' { 2 * Self::TX } else { 1 }];
            self.waits = letter != b'l';
        }
        if self.waits {
            self.waits = false;
            wire.seen.wake().wake();
            return Ok(io::Step::Wait.into());
        }
        while !self.owed.is_empty() {
            let count = wire.out.space().pour(&self.owed);
            if count == 0 {
                return Ok(wire.out.tide().full().into());
            }
            drop(self.owed.drain(..count));
        }
        let due = wire.seen.now.until(Span::ms(5));
        Ok(io::Step::Wait.by(due))
    }
}

/// a row that waits for its next pass does not time out: its due was for input, and that has come
#[test]
fn late() {
    common::run::<common::Pick<Slow, 2, 4>, _>(2, DEPTH, |t| {
        t.fill(2);
        t.peer(1).bytes(b"a");
        t.lab.pass();
        t.lab.time(5);
        t.peer(0).bytes(b"l");
        t.peer(1).bytes(b"b");
        for _ in 0..4 {
            t.lab.pass();
        }
        assert!(t.gauge.said.gone.borrow().is_empty(), "nobody has gone");
        assert_eq!(t.peer(0).got(), [b'l'; 16]);
        assert_eq!(t.peer(1).got(), b"ab");
    });
}

/// the bells of all rows that waited
#[derive(Default)]
struct Bells<'d>(Vec<wake::Wake<'d>>);

impl worker::Host for Bells<'_> {
    type Log = ();
}

/// answers `l` with two pages, any other letter with itself, `a` after a bell; then rests
struct Calm {
    owed: Vec<u8>,
    waits: bool,
}

impl<'d> io::Protocol<'d> for Calm {
    type Host = Bells<'d>;
    type Hold = ();
    type Work = ();
    type Load = &'d [u8];
    type Error = queue::Full;
    const RX: usize = 8;
    const TX: usize = 8;
    const DUPLEX: bool = true;
    const FIRST: bool = false;

    fn open(_: &mut Self::Host, _: &mut (), _: io::Origin) -> Self {
        Self {
            owed: Vec::new(),
            waits: false,
        }
    }

    fn turn<'w, O: io::Out<'w, Self::Load>>(
        &mut self,
        io::Turn { host, io: wire, .. }: io::Turn<'_, 'w, 'd, Self, O>,
    ) -> Result<io::Pause, queue::Full> {
        if let Some(&mut [letter]) = wire.input.take(1) {
            self.owed = vec![letter; if letter == b'l' { 2 * Self::TX } else { 1 }];
            self.waits = letter == b'a';
        }
        if self.waits {
            self.waits = false;
            host.0.push(wire.seen.wake());
            wire.seen.wake().wake();
            return Ok(io::Step::Wait.into());
        }
        while !self.owed.is_empty() {
            let count = wire.out.space().pour(&self.owed);
            if count == 0 {
                return Ok(wire.out.tide().full().into());
            }
            drop(self.owed.drain(..count));
        }
        Ok(io::Step::Rest.into())
    }
}

/// a row whose bell ran it before its queued turn is at rest, and times out like any other
#[test]
fn calm() {
    common::run::<common::Pick<Calm, 2, 4>, _>(2, DEPTH, |t| {
        t.fill(2);
        t.peer(1).bytes(b"a");
        t.lab.pass();
        t.peer(0).bytes(b"l");
        t.peer(1).bytes(b"c");
        for bell in t.lab.work.host.0.drain(..) {
            bell.wake();
        }
        for _ in 0..4 {
            t.lab.pass();
        }
        assert_eq!(t.peer(1).got(), b"ac");
        use dope_test::play::What;
        let mark = t.asked().len();
        t.lab.time(60_001);
        t.lab.pass();
        assert_eq!(t.asked()[mark..], [What::End, What::End]);
    });
}
