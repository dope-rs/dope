use crate::common;
use dope::queue;
use dope_manifold::io;
use dope_test::play;

/// echoes: at once, or after its own bell for a lowercase letter
struct Echo {
    rung: bool,
}

impl<'d> io::Protocol<'d> for Echo {
    type Host = common::Host<()>;
    type Hold = ();
    type Work = ();
    type Load = &'d [u8];
    type Error = queue::Full;
    const RX: usize = 64;
    const TX: usize = 64;
    const DUPLEX: bool = false;
    const FIRST: bool = false;

    fn open(_: &mut Self::Host, _: &mut (), _: io::Origin) -> Self {
        Self { rung: false }
    }

    fn turn<'w, O: io::Out<'w, Self::Load>>(
        &mut self,
        io::Turn { io: wire, .. }: io::Turn<'_, 'w, 'd, Self, O>,
    ) -> Result<io::Pause, queue::Full> {
        use dope_manifold::io::Step;
        let first = wire.input.bytes().first().copied();
        if !self.rung && first.is_some_and(|letter| letter.is_ascii_lowercase()) {
            self.rung = true;
            wire.seen.wake().wake();
            return Ok(Step::Wait.into());
        }
        self.rung = false;
        let (input, mut out) = (&mut wire.input, wire.out.space());
        let count = input.bytes().len().min(out.spare());
        out.put(&input.bytes()[..count])?;
        input.take(count).expect("what was said back");
        Ok(Step::Rest.into())
    }
}

#[derive(Clone, Copy, Debug)]
enum Move {
    /// the peer sends before a receive is submitted
    Say([u8; 2]),
    /// how many bytes the peer accepts
    Room(Option<usize>),
    /// entries the kernel thread has taken when an enter returns
    Read(Option<u32>),
    Pass,
}

const MOVES: [Move; 8] = [
    Move::Say(*b"AB"),
    Move::Say(*b"ab"),
    Move::Room(Some(1)),
    Move::Room(None),
    Move::Read(Some(0)),
    Move::Read(Some(1)),
    Move::Read(None),
    Move::Pass,
];
const COUNT: u32 = 4;

/// the echo stays in order for every path of moves
fn walk<T: play::Taker>(stands: bool, is_blind: bool) {
    for path in 0..MOVES.len().pow(COUNT) {
        use crate::common::{Pick, over};
        use dope_sys::ring::Depth;
        let steps = (0..COUNT).map(|at| MOVES[path / MOVES.len().pow(at) % MOVES.len()]);
        let steps: Vec<_> = steps.collect();
        let is_slow = steps.iter().any(|step| matches!(step, Move::Read(Some(_))));
        if is_slow && !T::AWAY && !is_blind {
            continue;
        }
        over::<T, Pick<Echo, 1, 4>, _>(1, [Depth::fixed::<16>(); 2], |t| {
            use std::net::SocketAddr;
            t.come(stands.then(|| SocketAddr::from(([10, 0, 0, 1], 1))));
            if is_blind {
                t.lab.net.blind();
            }
            let (mut said, mut heard) = (Vec::new(), Vec::new());
            let ending = [Move::Read(None), Move::Room(None)];
            for step in steps.iter().copied().chain(ending).chain([Move::Pass; 24]) {
                use dope_test::play::What;
                match step {
                    Move::Say(bytes) => {
                        t.peer(0).say(&bytes);
                        said.extend(bytes);
                    }
                    Move::Room(room) => t.peer(0).space(room),
                    Move::Read(count) => t.lab.net.take(count),
                    Move::Pass => {
                        t.lab.pass();
                    }
                }
                heard.extend(t.peer(0).got());
                if t.peer(0).is_flying(What::Send) {
                    heard.extend(t.peer(0).sent(1));
                }
                assert!(
                    said.starts_with(&heard),
                    "{said:?}, heard {heard:?}: {steps:?}"
                );
            }
            assert_eq!(said, heard, "{steps:?}");
        });
    }
}

/// entries taken by a kernel thread
#[test]
fn order() {
    use dope_test::play::Beside;
    walk::<Beside>(false, false);
    walk::<Beside>(true, false);
}

/// entries taken as the worker enters
#[test]
fn plain() {
    walk::<play::Enter>(false, false);
    walk::<play::Enter>(true, false);
}

/// a kernel thread that the ring does not report
#[test]
#[should_panic(expected = "heard")]
fn blind() {
    walk::<play::Enter>(true, true);
}
