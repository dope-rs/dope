use crate::{
    lanes::{self, ask},
    wrap::layers,
};
use dope::queue;
use dope_manifold::io;
use dope_test::play;

#[test]
fn slow() {
    for count in [3, 9] {
        ask::run::<lanes::Shop>(2, |t| {
            ask::read(t, lanes::CLIENT, b"1\n");
            ask::read(t, lanes::CLIENT + 1, b"2\n");
            ask::connect(t);
            assert_eq!(ask::send(t, lanes::USER), b"1\n2\n");
            let mut whole = String::from("= ");
            for part in 0..count {
                let bytes = format!("+{part}xxxxxxxxxxxxxxx\n");
                ask::read(t, lanes::USER, bytes.as_bytes());
                whole.push_str(&bytes);
            }
            ask::read(t, lanes::USER, b"end\nother\n");
            assert_eq!(ask::send(t, lanes::CLIENT + 1), b"= other\n");
            whole.push_str("end\n");
            let answer = if count == 3 {
                whole.as_bytes()
            } else {
                b"503\n"
            };
            assert_eq!(ask::send(t, lanes::CLIENT), answer);
        });
    }
}

#[test]
fn dies() {
    ask::run::<layers::Mux<lanes::Shop, 4>>(1, |t| {
        use libc::EPIPE;
        ask::read(t, lanes::CLIENT, b"\x01\x021\n\x02\x022\n");
        ask::connect(t);
        assert_eq!(t.net.at(lanes::USER).sent(2), b"1\n");
        ask::pass(t, 0);
        t.net.at(lanes::USER).bytes(b"one\n");
        t.net.at(lanes::USER).fail(play::What::Send, EPIPE);
        ask::pass(t, 0);
        assert_eq!(ask::send(t, lanes::CLIENT), b"\x01\x06= one\n\x02\x04503\n");
        assert!(matches!(t.work.host.trace.ends[..], [io::Cause::Native(_)]));
    });
}

#[test]
fn gone() {
    ask::run::<layers::Mux<lanes::Shop, 4>>(3, |t| {
        use libc::ECONNRESET;
        for i in 0..2 {
            ask::read(t, lanes::CLIENT + i, b"\x01\x021\n");
        }
        ask::connect(t);
        assert_eq!(ask::send(t, lanes::USER), b"1\n1\n");
        t.net.at(lanes::USER).bytes(b"one\ntwo\n!\n");
        t.net.at(lanes::CLIENT).fail(play::What::Recv, ECONNRESET);
        t.net.at(lanes::CLIENT + 2).bytes(b"\x01\x023\n");
        t.enter();
        assert!(!t.net.is_told());
        ask::pass(t, 0);
        assert_eq!(t.work.host.trace.ends, [io::Cause::Protocol(queue::Full)]);
        assert_eq!(ask::send(t, lanes::CLIENT + 1), b"\x01\x06= two\n");
        assert!(!t.net.at(lanes::CLIENT).is_flying(play::What::Send));
        ask::connect(t);
        assert_eq!(ask::send(t, lanes::USER), b"3\n");
        ask::read(t, lanes::USER, b"ok\n");
        assert_eq!(ask::send(t, lanes::CLIENT + 2), b"\x01\x05= ok\n");
    });
}

struct Leave;

impl<'d> io::Protocol<'d> for Leave {
    type Host = lanes::App<'d>;
    type Hold = ();
    type Work = lanes::Wait<'d>;
    type Load = &'d [u8];
    type Error = queue::Full;
    const RX: usize = 512;
    const TX: usize = 4096;
    const DUPLEX: bool = true;
    const FIRST: bool = false;

    fn open(_: &mut Self::Host, _: &mut (), _: io::Origin) -> Self {
        Self
    }

    fn turn<'w, O: io::Out<'w, Self::Load>>(
        &mut self,
        io::Turn {
            work,
            host,
            io: wire,
            ..
        }: io::Turn<'_, 'w, 'd, Self, O>,
    ) -> Result<io::Pause, queue::Full> {
        use dope_manifold::{desk::Look, io::Step};
        let wake = wire.seen.wake();
        let (input, mut space) = (&mut wire.input, wire.out.space());
        match work.keep().look(&host.users) {
            Look::Idle(idle) => {
                if input.take(2).is_none() {
                    return Ok(Step::Rest.into());
                }
                idle.ask(&mut host.users, wake, 1);
                Ok(Step::Read.into())
            }
            Look::Busy(_) if input.is_empty() => Ok(Step::Read.into()),
            Look::Busy(_) => {
                input.take(1);
                space.put(b"bye")?;
                Ok(Step::Close.into())
            }
            Look::Done(_, mut busy) => {
                space.put(busy.take(usize::MAX))?;
                Ok(Step::Rest.into())
            }
        }
    }
}

#[test]
fn asker() {
    ask::run::<Leave>(2, |t| {
        t.net.at(lanes::CLIENT).bytes(b"1\n");
        t.net.at(lanes::CLIENT + 1).bytes(b"1\n");
        ask::pass(t, 0);
        ask::connect(t);
        assert_eq!(ask::send(t, lanes::USER), b"1\n1\n");
        ask::read(t, lanes::CLIENT, b"x");
        assert!(t.net.at(lanes::CLIENT).is_flying(play::What::Send));
        t.net.at(lanes::USER).bytes(b"one\n");
        ask::pass(t, 4);
        ask::pass(t, 0);
        ask::read(t, lanes::USER, b"two\n");
        assert_eq!(ask::send(t, lanes::CLIENT + 1), b"two\n");
        assert_eq!(ask::send(t, lanes::CLIENT), b"bye");
    });
}

#[test]
fn lane() {
    ask::run::<lanes::Shop>(1, |t| {
        use crate::lanes::ask::start;
        start(t, b"1\n", b"1\n");
        ask::read(t, lanes::USER, b"one\n");
        assert_eq!(ask::send(t, lanes::CLIENT), b"= one\n");
        ask::read(t, lanes::USER, b"~\n");
        ask::read(t, lanes::CLIENT, b"2\n");
        assert_eq!(ask::send(t, lanes::USER), b"quit");
        assert!(!t.net.at(lanes::USER).is_flying(play::What::Send));
        assert_eq!(t.work.host.trace.ends, [io::Cause::Done]);
    });
}
