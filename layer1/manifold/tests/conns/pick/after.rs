use crate::common;
use dope::queue;
use dope_manifold::io;
use dope_sys::ring;

const DEPTH: [ring::Depth; 2] = [ring::Depth::fixed::<64>(); 2];

/// answers `l` with two pages, `c` with itself and close, `s` with a spent turn, `n` with nothing
#[derive(Default)]
struct Much {
    owed: Vec<u8>,
    last: bool,
}

impl<'d> io::Protocol<'d> for Much {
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
        Self::default()
    }

    fn turn<'w, O: io::Out<'w, Self::Load>>(
        &mut self,
        io::Turn { io: wire, .. }: io::Turn<'_, 'w, 'd, Self, O>,
    ) -> Result<io::Pause, queue::Full> {
        use dope_manifold::io::Step;
        while let Some(&mut [letter]) = wire.input.take(1) {
            self.last = letter == b'c';
            let count = match letter {
                b'l' => 2 * Self::TX,
                b's' | b'n' => 0,
                _ => 1,
            };
            self.owed.extend(vec![letter; count]);
            if letter == b's' {
                loop {
                    if wire.units.spend().is_err() {
                        return Ok(Step::Spent.into());
                    }
                }
            }
        }
        while !self.owed.is_empty() {
            let count = wire.out.space().pour(&self.owed);
            if count == 0 {
                return Ok(wire.out.tide().full().into());
            }
            drop(self.owed.drain(..count));
        }
        Ok(if self.last {
            Step::Close.into()
        } else {
            Step::Rest.into()
        })
    }
}

/// passes until row 1 closes while row 0 writes on, `before` it and `beside` it
fn close(before: usize, beside: usize) -> usize {
    let mut passes = 0;
    common::run::<common::Pick<Much, 2, 4>, _>(2, DEPTH, |t| {
        t.fill(2);
        for _ in 0..before {
            t.peer(0).bytes(b"l");
            t.lab.pass();
        }
        t.peer(1).bytes(b"c");
        while t.gauge.said.gone.borrow().is_empty() {
            if passes < beside {
                t.peer(0).bytes(b"l");
            }
            t.lab.pass();
            passes += 1;
            assert!(passes < 100, "never");
        }
        t.lab.calm();
        let said = before + beside.min(passes);
        assert_eq!(t.peer(0).got().len(), said * 2 * 8, "a page is lost");
    });
    passes
}

#[test]
fn closes() {
    let alone = close(0, 0);
    for (before, beside) in [(0, 1), (0, 9), (1, 0), (9, 0), (9, 9)] {
        assert_eq!(
            close(before, beside),
            alone,
            "{before} before, {beside} beside"
        );
    }
}

/// passes until input behind an earlier answer is answered, with or without a busy row beside
fn older(beside: bool) -> usize {
    let mut passes = 0;
    common::run::<common::Pick<Much, 4, 2>, _>(3, DEPTH, |t| {
        t.fill(3);
        t.peer(1).space(Some(8));
        for row in 0..2 {
            t.peer(row).bytes(b"l");
        }
        // the short send of row 1 completes within the second pass
        for _ in 0..2 {
            t.lab.pass();
        }
        assert_eq!(t.peer(0).got(), [b'l'; 16]);
        if beside {
            t.peer(2).bytes(b"l");
        }
        t.peer(0).bytes(b"x");
        while t.peer(0).got().is_empty() {
            t.lab.pass();
            passes += 1;
            assert!(passes < 100, "never");
        }
    });
    passes
}

#[test]
fn words() {
    assert_eq!(older(true), older(false), "he waits for a later word");
}

/// a row that input ran before its queued turn is at rest afterwards
#[test]
fn rests() {
    common::run::<common::Pick<Much, 1, 4>, _>(1, DEPTH, |t| {
        t.open();
        t.peer(0).bytes(b"s");
        t.lab.pass();
        t.peer(0).bytes(b"n");
        t.lab.pass();
        t.lab.work.tell();
        for _ in 0..3 {
            t.lab.pass();
        }
        assert_eq!(*t.gauge.said.gone.borrow(), [0], "nobody has told him");
    });
}
