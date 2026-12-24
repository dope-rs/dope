use crate::{common, pick};
use dope::queue;
use dope_manifold::io;

/// echoes lines; `.` closes, `!` is an error
struct Line;

impl<'d> io::Protocol<'d> for Line {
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
        use dope_manifold::io::Step;
        let bytes = wire.input.bytes();
        let Some(end) = bytes.iter().position(|&b| b == b'\n') else {
            return Ok(Step::Rest.into());
        };
        match bytes[0] {
            b'.' => {
                wire.input.take(end + 1);
                return Ok(Step::Close.into());
            }
            b'!' => return Err(queue::Full),
            _ => {}
        }
        if wire.out.space().put(&bytes[..=end]).is_err() {
            return Ok(wire.out.tide().full().into());
        }
        wire.input.take(end + 1);
        Ok(Step::Rest.into())
    }

    fn end(self, host: &mut Self::Host, cause: io::Cause<queue::Full>) {
        host.0.push(cause);
    }
}

type Game<'r, 'd, const R: u32> = common::Game<'r, 'd, common::Pick<Line, R, 4>>;

/// how a guest goes who has left something unread
#[derive(Clone, Copy, Debug)]
enum Way {
    Shut,
    Reset,
    Close,
    Error,
    Late,
}

const WAYS: [Way; 5] = [Way::Shut, Way::Reset, Way::Close, Way::Error, Way::Late];

fn line(guest: usize, size: usize) -> Vec<u8> {
    let mut line = vec![b'a' + (guest % 26) as u8; size];
    line[size - 1] = b'\n';
    line
}

fn ask<const R: u32>(t: &mut Game<'_, '_, R>, row: u32, line: &[u8], cut: usize) {
    for part in [&line[..cut], &line[cut..]] {
        if !part.is_empty() {
            t.peer(row).bytes(part);
            t.lab.pass();
        }
    }
    assert_eq!(t.peer(row).got(), line, "row {row}, cut at {cut}");
    t.lab.calm();
}

/// what a guest leaves unread is never the next one's
#[test]
fn guests() {
    common::run::<common::Pick<Line, 1, 4>, _>(1, pick::DEPTH, |t| {
        let (mut guest, mut now) = (0, 0);
        for way in WAYS {
            for left in 1..60 {
                use dope_test::play::What;
                assert_eq!(t.open(), 0);
                let rest = line(guest, 64);
                t.peer(0).bytes(&rest[..left]);
                t.lab.calm();
                assert_eq!(t.peer(0).room(), 64 - left, "{way:?}");
                match way {
                    Way::Shut => t.peer(0).bytes(b""),
                    Way::Reset => {
                        use libc::ECONNRESET;
                        t.peer(0).fail(What::Pick, ECONNRESET);
                    }
                    Way::Close => t.peer(0).bytes(b"\n.\nx"),
                    Way::Error => t.peer(0).bytes(b"\n!\nx"),
                    Way::Late => {
                        now += 10_000;
                        t.lab.time(now);
                    }
                }
                t.lab.calm();
                if t.peer(0).is_flying(What::Pick) {
                    // the row drains until its peer is gone
                    t.peer(0).bytes(b"");
                    t.lab.calm();
                }
                t.peer(0).got();
                assert_eq!(t.lab.work.host.0.len(), guest + 1, "{way:?}, {left} left");
                guest += 1;
                assert_eq!(t.open(), 0);
                for (size, cut) in [(3, 0), (64, 63), (left + 1, left), (2, 1)] {
                    ask(t, 0, &line(guest, size), cut);
                }
                t.peer(0).bytes(b"");
                t.lab.calm();
                guest += 1;
            }
        }
    });
}

/// two rows hand one memory to each other, a long rest before each short one
#[test]
fn hands() {
    common::run::<common::Pick<Line, 2, 4>, _>(2, pick::DEPTH, |t| {
        use crate::pick::count;
        t.fill(2);
        for size in 2..=64 {
            for cut in 1..size {
                let longest = line(size + cut, 64);
                ask(t, 0, &longest, 63);
                ask(t, 1, &line(cut, size), cut);
            }
        }
        t.peer(0).bytes(b"mine");
        assert_eq!(count(&mut t.lab).allocs, 0, "the memory is there");
        t.peer(1).bytes(b"yours");
        t.lab.calm();
        for (row, whole) in [(1, &b"yours\n"[..]), (0, b"mine\n")] {
            t.peer(row).bytes(b"\n");
            t.lab.pass();
            assert_eq!(t.peer(row).got(), whole);
        }
    });
}
