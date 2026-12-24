use crate::common;
use dope::queue;
use dope_manifold::{conn, io};
use dope_sys::ring;
use std::ops;

const DEPTH: [ring::Depth; 2] = [ring::Depth::fixed::<8>(), ring::Depth::fixed::<16>()];

/// answers every line with `= `
struct Nod;

impl<'d> io::Protocol<'d> for Nod {
    type Host = ();
    type Hold = ();
    type Work = ();
    type Load = &'d [u8];
    type Error = queue::Full;
    const RX: usize = 1024;
    const TX: usize = 256;
    const DUPLEX: bool = false;
    const FIRST: bool = false;

    fn open(_: &mut (), _: &mut (), _: io::Origin) -> Self {
        Self
    }

    fn turn<'w, O: io::Out<'w, Self::Load>>(
        &mut self,
        io::Turn { io: wire, .. }: io::Turn<'_, 'w, 'd, Self, O>,
    ) -> Result<io::Pause, queue::Full> {
        let (input, mut out) = (&mut wire.input, wire.out.space());
        let Some(end) = input.bytes().iter().position(|&b| b == b'\n') else {
            return Ok(io::Step::Rest.into());
        };
        out.put(b"= ")?;
        input.take(end + 1).expect("line");
        Ok(io::Step::Rest.into())
    }
}

/// when a peer that sends `piece` every nine seconds is cut, in seconds
fn drip<P: for<'d> io::Protocol<'d, Hold = (), Host = ()>>(
    piece: &[u8],
    lines: usize,
) -> Option<u64> {
    let mut end = None;
    common::run::<common::Own<P, true>, _>(1, DEPTH, |t| {
        t.open();
        for sec in (0..900).step_by(9) {
            t.lab.time(sec * 1_000);
            t.lab.pass();
            if t.peer(0).room() == 0 {
                end = Some(sec);
                return;
            }
            t.peer(0).bytes(piece);
            t.lab.pass();
            for _ in 0..lines {
                t.peer(0).sent(usize::MAX);
            }
        }
    });
    end
}

#[test]
fn plain() {
    assert_eq!(drip::<Nod>(b"1", 0), Some(18));
    assert_eq!(drip::<Nod>(b"1\n1", 1), None);
}

#[test]
fn layer() {
    use crate::wrap::layers::{Tls, wrap};
    let [one, line] = [b"1".as_slice(), b"1\n1"].map(|bytes| wrap(bytes, 254));
    assert_eq!(drip::<Tls<Nod>>(&one, 0), Some(18));
    assert_eq!(drip::<Tls<Nod>>(&line, 1), None);
}

/// stays after a timeout
struct Patient;

impl<'d> io::Protocol<'d> for Patient {
    type Host = common::Host<u64>;
    type Hold = ();
    type Work = ();
    type Load = &'d [u8];
    type Error = queue::Full;
    const RX: usize = 64;
    const TX: usize = 64;
    const DUPLEX: bool = false;
    const FIRST: bool = true;

    fn open(_: &mut Self::Host, _: &mut (), _: io::Origin) -> Self {
        Self
    }

    fn turn<'w, O: io::Out<'w, Self::Load>>(
        &mut self,
        io::Turn { host, .. }: io::Turn<'_, 'w, 'd, Self, O>,
    ) -> Result<io::Pause, queue::Full> {
        host.0 += 1;
        Ok(io::Step::Read.into())
    }

    fn late(&mut self, _: Option<&mut ()>) -> ops::ControlFlow<()> {
        ops::ControlFlow::Continue(())
    }
}

fn waits<K>()
where
    K: for<'d> conn::Kind<
            'd,
            Protocol = Patient,
            Pace = K,
            Door = conn::Listen<'d, common::Gauge, 1>,
        > + io::Pace,
{
    common::run::<K, _>(1, DEPTH, |t| {
        t.open();
        let read = K::READ.get();
        for ms in (0..5 * read).step_by(100) {
            t.lab.time(ms);
            t.lab.calm();
            assert_eq!(t.lab.work.host.0, 1 + ms / read);
        }
        assert!(t.gauge.said.gone.borrow().is_empty());
    });
}

#[test]
fn patient() {
    waits::<common::Own<Patient, true>>();
    waits::<common::Pick<Patient, 1, 4>>();
}

/// half a line gets its full time, whoever used the seat before
fn halves<K>()
where
    K: for<'d> conn::Kind<'d, Protocol = Nod, Pace = K, Door = conn::Listen<'d, common::Gauge, 1>>
        + io::Pace,
{
    common::run::<K, _>(2, DEPTH, |t| {
        t.fill(2);
        let mut ms = 0;
        for (slow, pause) in [0, 0, 1, 0, 1, 1].into_iter().zip([1, 2, 1, 2, 1, 1]) {
            use dope_test::play::What;
            t.peer(slow).bytes(b"1");
            assert_eq!(t.lab.calm(), K::READ);
            t.lab.time(ms + 1);
            t.peer(slow).bytes(b"\n");
            t.lab.calm();
            if t.peer(slow).is_flying(What::Send) {
                t.peer(slow).sent(2);
            }
            ms += pause * K::READ.get();
            t.lab.time(ms);
            t.lab.calm();
        }
        assert!(t.gauge.said.gone.borrow().is_empty());
        t.peer(1).bytes(b"1");
        t.lab.calm();
        t.lab.time(ms + K::READ.get());
        t.lab.calm();
        assert_eq!(*t.gauge.said.gone.borrow(), [1]);
    });
}

#[test]
fn half() {
    halves::<common::Own<Nod, true>>();
    halves::<common::Pick<Nod, 2, 4>>();
}
