use crate::{common, own};
use dope::{queue, timer, wake};
use dope_manifold::{conn, io};
use dope_test::play;
use std::ops;

type Pair = common::Own<own::Key<true>, true>;

#[test]
fn clock() {
    for start in [0, 5, u32::MAX - 30_000, u32::MAX - 1, 1 << 31] {
        common::run::<common::Own<own::Key<false>, true>, _>(1, own::DEPTH, |t| {
            use dope_test::Clock;
            let start = u64::from(start);
            t.lab.time(start);
            t.open();
            let due = t.lab.now.after(timer::Span::ms(60_000));
            assert!(!due.is_none() && !due.is_past(Clock::tick(start + 59_998)));
            assert!(due.is_past(Clock::tick(start + 60_001)));
            common::tick(&mut t.lab, start + 59_000);
            assert!(t.peer(0).is_flying(play::What::Recv));
            common::tick(&mut t.lab, start + 60_002);
            t.lab.pass();
            assert_eq!(t.lab.work.host.ends, [io::Cause::Late]);
            assert!(t.peer(0).is_flying(play::What::Accept));
        });
    }
}

#[test]
fn silent() {
    for talks in [false, true] {
        common::run::<Pair, _>(1, own::DEPTH, |t| {
            t.open();
            assert_eq!(t.talk(&[b"c"], usize::MAX), b"SECRET");
            assert!(t.asked().ends_with(&[play::What::Recv, play::What::Shut]));
            for i in 1..=9 {
                t.lab.time(i * 100);
                if talks {
                    t.peer(0).bytes(b"more");
                }
                t.lab.pass();
                assert!(t.peer(0).is_flying(play::What::Recv));
                assert!(!t.peer(0).is_flying(play::What::Accept));
            }
            common::tick(&mut t.lab, 1100);
            t.lab.pass();
            assert!(t.peer(0).is_flying(play::What::Accept));
            assert_eq!(t.lab.work.host.ends, [io::Cause::Done]);
        });
    }
}

#[test]
fn partial() {
    common::run::<common::Own<own::Key<false>, true>, _>(1, own::DEPTH, |t| {
        t.open();
        t.peer(0).bytes(b"a");
        t.lab.pass();
        t.lab.time(6_000);
        assert_eq!(t.peer(0).sent(3), b"SEC");
        t.lab.pass();
        common::tick(&mut t.lab, 11_000);
        assert_eq!(t.lab.work.host.ends, [io::Cause::Late]);
    });
}

#[test]
fn stuck() {
    common::run::<Pair, _>(1, own::DEPTH, |t| {
        t.open();
        t.peer(0).bytes(b"a");
        t.lab.pass();
        for i in 1..=12 {
            t.lab.time(i * 1000);
            if t.peer(0).is_flying(play::What::Recv) {
                t.peer(0).bytes(b"n");
            }
            if t.lab.pass() == timer::Span::ZERO {
                t.lab.pass();
            }
        }
        assert_eq!(t.lab.work.host.ends, [io::Cause::Late]);
        assert!(t.peer(0).is_flying(play::What::Accept));
    });
}

fn empty(t: &mut common::Game<'_, '_, Pair>) {
    assert!(t.lab.work.ring.is_empty(), "{:?}", t.asked());
    assert_eq!(t.lab.work.host.ends.len(), 1);
    assert_eq!(*t.gauge.said.gone.borrow(), [0]);
    assert_eq!(t.asked().last(), Some(&play::What::Close));
    assert!(t.peer(0).is_flying(play::What::Accept));
    assert_eq!(t.lab.net.count(), 2);
    assert_eq!(t.open(), 0);
    assert!(!t.peer(0).is_flying(play::What::Accept));
    assert_eq!(t.peer(0).room(), 16);
    assert_eq!(t.talk(&[b"n"], 1), b"");
}

#[test]
fn failed() {
    for flying in [false, true] {
        common::run::<Pair, _>(1, own::DEPTH, |t| {
            t.open();
            if flying {
                t.peer(0).bytes(b"a");
                t.lab.pass();
            }
            t.peer(0).bytes(b"x");
            t.lab.pass();
            assert_eq!(t.lab.work.host.ends, [io::Cause::Protocol(queue::Full)]);
            if flying {
                assert!(t.asked().ends_with(&[play::What::Reset, play::What::End]));
                assert!(!t.peer(0).is_flying(play::What::Accept));
                t.lab.pass();
            }
            let sends = t
                .asked()
                .into_iter()
                .filter(|&op| op == play::What::Send)
                .count();
            assert_eq!(sends, usize::from(flying));
            empty(t);
        });
    }
}

#[test]
fn order() {
    use dope_sys::ring::Depth;
    let depth = [own::DEPTH[0], Depth::fixed::<1>()];
    for turn in 0..6 {
        for first in *b"ac" {
            for late in [false, true] {
                common::run::<Pair, _>(1, depth, |t| {
                    t.lab.net.turn(turn);
                    t.open();
                    t.peer(0).bytes(&[first]);
                    t.lab.pass();
                    if first == b'c' {
                        t.peer(0).sent(6);
                        t.lab.pass();
                    }
                    if late {
                        common::tick(&mut t.lab, 11_000);
                    } else {
                        if first == b'a' {
                            t.peer(0).sent(6);
                        }
                        t.peer(0).bytes(b"");
                        t.lab.enter();
                    }
                    // keep the chosen order while landing one answer per pass
                    t.lab.net.turn(0);
                    // an early end is reissued behind the outstanding pages
                    for _ in 0..4 {
                        assert!(!t.peer(0).is_flying(play::What::Accept));
                        t.lab.pass();
                        if t.lab.work.ring.is_empty() {
                            break;
                        }
                    }
                    assert_eq!(t.asked().contains(&play::What::End), late);
                    empty(t);
                });
            }
        }
        for op in [play::What::Recv, play::What::Send] {
            use libc::{EIO, EPIPE};
            for errno in [EIO, EPIPE] {
                common::run::<Pair, _>(1, own::DEPTH, |t| {
                    use std::num::NonZeroI32;
                    t.open();
                    t.peer(0).bytes(b"a");
                    t.lab.pass();
                    t.peer(0).fail(op, errno);
                    if turn % 2 == 1 {
                        if op == play::What::Recv {
                            t.peer(0).sent(6);
                        } else {
                            t.peer(0).bytes(b"n");
                        }
                    }
                    t.lab.pass();
                    t.lab.pass();
                    let [io::Cause::Native(code)] = t.lab.work.host.ends[..] else {
                        panic!("native error lost")
                    };
                    assert_eq!(NonZeroI32::from(code).get(), errno);
                    empty(t);
                });
            }
        }
    }
    for first in *b"nrkc" {
        common::run::<Pair, _>(1, own::DEPTH, |t| {
            t.open();
            t.peer(0).bytes(&[first]);
            t.lab.pass();
            common::tick(&mut t.lab, 60_002);
            t.lab.pass();
            assert_eq!(t.lab.work.host.ends, [io::Cause::Late]);
            empty(t);
        });
    }
}

struct Half;

impl<'d> io::Protocol<'d> for Half {
    type Host = common::Host<Vec<io::Cause<queue::Full>>>;
    type Hold = ();
    type Work = ();
    type Load = &'d [u8];
    type Error = queue::Full;
    const RX: usize = 64;
    const TX: usize = 64;
    const DUPLEX: bool = false;
    const FIRST: bool = false;

    fn open(_: &mut Self::Host, _: &mut (), _: io::Origin) -> Self {
        Self
    }

    fn turn<'w, O: io::Out<'w, Self::Load>>(
        &mut self,
        io::Turn { io: wire, .. }: io::Turn<'_, 'w, 'd, Self, O>,
    ) -> Result<io::Pause, queue::Full> {
        let (input, mut out) = (&mut wire.input, wire.out.space());
        let Some(&mut [byte]) = input.take(1) else {
            return Ok(io::Step::Rest.into());
        };
        match byte {
            b'h' => out.put(b"half"),
            b'w' => out.put(b"whole"),
            b'.' => out.put(b" end"),
            _ => return Err(queue::Full),
        }?;
        Ok(match byte {
            b'h' => io::Step::Read.into(),
            b'w' => io::Step::Rest.into(),
            _ => io::Step::Close.into(),
        })
    }

    fn end(self, host: &mut Self::Host, cause: io::Cause<queue::Full>) {
        host.0.push(cause);
    }
}

fn end(bytes: &[u8], reply: &[u8], cause: io::Cause<queue::Full>, reset: bool) {
    common::run::<common::Own<Half, true>, _>(1, own::DEPTH, |t| {
        t.open();
        let parts: Vec<_> = bytes.chunks(1).collect();
        assert_eq!(t.talk(&parts, usize::MAX), reply);
        if cause == io::Cause::Peer {
            t.peer(0).bytes(b"");
        }
        for sec in [10, 11, 62, 63] {
            common::tick(&mut t.lab, sec * 1_000);
        }
        assert_eq!(t.lab.work.host.0, [cause]);
        assert_eq!(*t.gauge.said.gone.borrow(), [0]);
        let log = t.asked();
        assert_eq!(log.contains(&play::What::Reset), reset, "{log:?}");
        assert_eq!(log.last(), Some(&play::What::Close));
        assert!(t.peer(0).is_flying(play::What::Accept));
    });
}

#[test]
fn fails() {
    let cause = io::Cause::Protocol(queue::Full);
    end(b"h!", b"half", cause, true);
    end(b"!", b"", cause, true);
}

#[test]
fn late() {
    end(b"h", b"half", io::Cause::Late, true);
    end(b"w", b"whole", io::Cause::Late, false);
}

#[test]
fn over() {
    end(b"h.", b"half end", io::Cause::Done, false);
    end(b"w", b"whole", io::Cause::Peer, false);
}

struct Heir;

#[derive(Default)]
struct Will<'d> {
    lost: usize,
    turns: usize,
    wake: Option<wake::Wake<'d>>,
    ends: Vec<io::Cause<queue::Full>>,
}

impl<'d> io::Protocol<'d> for Heir {
    type Host = common::Host<Will<'d>>;
    type Hold = ();
    type Work = ();
    type Load = &'d [u8];
    type Error = queue::Full;
    const RX: usize = 64;
    const TX: usize = 64;
    const DUPLEX: bool = false;
    const FIRST: bool = false;

    fn open(_: &mut Self::Host, _: &mut (), _: io::Origin) -> Self {
        Self
    }

    fn turn<'w, O: io::Out<'w, Self::Load>>(
        &mut self,
        io::Turn { host, io: wire, .. }: io::Turn<'_, 'w, 'd, Self, O>,
    ) -> Result<io::Pause, queue::Full> {
        use crate::own::LOAD;
        use dope_manifold::io::Text;
        host.0.turns += 1;
        match wire.input.take(1).as_deref() {
            Some(b"s") => assert!(wire.out.send(Text::Load(&mut LOAD.into())).is_ok()),
            None if host.0.wake.is_none() => return Ok(io::Step::Close.into()),
            _ => {}
        }
        host.0.wake = Some(wire.seen.wake());
        Ok(io::Step::Wait.into())
    }

    fn lost(&mut self, _: &mut (), _: &mut (), host: &mut Self::Host) -> ops::ControlFlow<()> {
        host.0.lost += 1;
        ops::ControlFlow::Continue(())
    }

    fn end(self, host: &mut Self::Host, cause: io::Cause<queue::Full>) {
        host.0.ends.push(cause);
    }
}

fn finish<'d, K>(t: &mut common::Game<'_, 'd, K>)
where
    K: conn::Kind<'d, Protocol = Heir>,
{
    let will = &t.lab.work.host.0;
    let (lost, turns) = (will.lost, will.turns);
    assert_ne!(lost, 0);
    for _ in 0..3 {
        t.lab.pass();
        let will = &t.lab.work.host.0;
        assert_eq!((will.lost, will.turns), (lost, turns));
        assert!(will.ends.is_empty() && t.gauge.said.gone.borrow().is_empty());
        assert_eq!(t.lab.net.count(), 1);
        assert!(!t.peer(0).is_flying(play::What::Accept));
    }
    t.lab.work.host.0.wake.take().expect("message").wake();
    t.lab.pass();
    assert_eq!(t.lab.work.host.0.ends, [io::Cause::Done]);
    assert_eq!(*t.gauge.said.gone.borrow(), [0]);
    assert_eq!(t.asked().last(), Some(&play::What::Close));
}

#[test]
fn lost() {
    use libc::ECONNRESET;
    common::run::<common::Own<Heir, true>, _>(1, own::DEPTH, |t| {
        t.open();
        t.peer(0).bytes(b"s");
        t.lab.pass();
        t.peer(0).fail(play::What::Send, ECONNRESET);
        t.lab.pass();
        let will = &t.lab.work.host.0;
        assert_eq!((will.lost, will.turns), (1, 1));
        finish(t);
    });
    for bytes in [b"h", b"s"] {
        use crate::common::Pick;
        common::run::<Pick<Heir, 1, 2>, _>(1, own::DEPTH, |t| {
            t.open();
            t.peer(0).space(Some(0));
            t.peer(0).bytes(bytes);
            for _ in 0..4 {
                t.lab.pass();
            }
            for what in [play::What::Send, play::What::Pick] {
                if t.peer(0).is_flying(what) {
                    t.peer(0).fail(what, ECONNRESET);
                    t.lab.pass();
                }
            }
            finish(t);
        });
    }
}
