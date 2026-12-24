use dope::wake;
use dope_manifold::{io, worker};

const WORDS: [&[u8]; 2] = [b"abcd", b"efgh"];

/// the bells of rows that wait
#[derive(Default)]
struct Host<'d>(Vec<wake::Wake<'d>>);

impl worker::Host for Host<'_> {
    type Log = ();
}

/// writes one word after each bell
struct Words(usize);

impl<'d> io::Protocol<'d> for Words {
    type Host = Host<'d>;
    type Hold = ();
    type Work = ();
    type Load = &'d [u8];
    type Error = io::Why;
    const RX: usize = 8;
    const TX: usize = 8;
    const DUPLEX: bool = false;
    const FIRST: bool = false;

    fn open(_: &mut Self::Host, _: &mut (), _: io::Origin) -> Self {
        Self(0)
    }

    fn turn<I: io::Io<'d, Peer = (), Load = Self::Load>>(
        &mut self,
        io::Turn {
            host, io: mut wire, ..
        }: io::Turn<'_, 'd, Self, I>,
    ) -> Result<io::Answer<I>, io::Why> {
        if wire.input().take(1).is_some() {
            host.0.push(wire.wake());
            return Ok(wire.wait());
        }
        wire.space()
            .put(WORDS[self.0])
            .map_err(|stall| stall.why())?;
        self.0 += 1;
        if self.0 == WORDS.len() {
            return Ok(wire.rest());
        }
        wire.wake().wake();
        Ok(wire.wait())
    }
}

/// three short sends, room for two completions: the third row waits for its own
#[test]
fn cut() {
    use crate::common::{Pick, run};
    use dope_sys::ring::Depth;
    const ROWS: u32 = 3;
    const DEPTH: [Depth; 2] = [Depth::fixed::<16>(), Depth::fixed::<2>()];
    run::<Pick<Words, ROWS, 4>, _>(ROWS, DEPTH, |t| {
        t.fill(ROWS);
        for row in 0..ROWS {
            t.peer(row).say(b"x");
            t.peer(row).space(Some(1));
        }
        for _ in 0..ROWS {
            t.lab.pass();
        }
        assert_eq!(t.lab.work.host.0.len(), ROWS as usize);
        for bell in t.lab.work.host.0.drain(..) {
            bell.wake();
        }
        t.lab.pass();
        assert!(!t.lab.work.ring.is_told(), "a return is held back");
        let mut heard: [Vec<u8>; ROWS as usize] = Default::default();
        for _ in 0..12 {
            t.lab.pass();
            for (row, heard) in (0..).zip(&mut heard) {
                use dope_test::play::What;
                heard.extend(t.peer(row).got());
                if t.peer(row).is_flying(What::Send) {
                    heard.extend(t.peer(row).sent(3));
                }
            }
        }
        for heard in heard {
            assert_eq!(heard, WORDS.concat());
        }
    });
}
