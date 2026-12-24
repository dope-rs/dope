use crate::common;
use dope::queue;
use dope_manifold::io;
use dope_sys::ring;

const DEPTH: [ring::Depth; 2] = [ring::Depth::fixed::<64>(); 2];
const SIZE: usize = 64;

/// counts input bytes by sender; answers each time if `SAYS`
struct Take<const SAYS: bool>;

impl<'d, const SAYS: bool> io::Protocol<'d> for Take<SAYS> {
    type Host = common::Host<[usize; 5]>;
    type Hold = ();
    type Work = ();
    type Load = &'d [u8];
    type Error = queue::Full;
    const RX: usize = SIZE;
    const TX: usize = 16;
    const DUPLEX: bool = false;
    const FIRST: bool = false;

    fn open(_: &mut Self::Host, _: &mut (), _: io::Origin) -> Self {
        Self
    }

    fn turn<'w, O: io::Out<'w, Self::Load>>(
        &mut self,
        io::Turn { io: wire, host, .. }: io::Turn<'_, 'w, 'd, Self, O>,
    ) -> Result<io::Pause, queue::Full> {
        use dope_manifold::io::Step;
        let (input, mut out) = (&mut wire.input, wire.out.space());
        let count = input.bytes().len();
        for &byte in input.take(count).into_iter().flatten().map(|byte| &*byte) {
            host.0[usize::from(byte)] += 1;
        }
        if SAYS {
            out.put(b"k")?;
        }
        Ok(Step::Rest.into())
    }
}

/// four windows, `SOME` endless senders and three single ones: a row that found no window is next
fn asks<const SAYS: bool, const SOME: u32>() {
    common::run::<common::Pick<Take<SAYS>, 8, 4>, _>(SOME + 3, DEPTH, |t| {
        t.fill(SOME + 3);
        for row in 0..SOME {
            t.peer(row).say(&[0; 16 * SIZE]);
        }
        for row in SOME..SOME + 3 {
            t.peer(row).say(&[1]);
        }
        for _ in 0..2 {
            t.lab.pass();
        }
        assert_eq!(t.lab.work.host.0[1], 3, "found no window, and is not next");
    });
}

/// two windows for five endless senders: strict turns, and no receive without a window
fn round<const SAYS: bool>() {
    common::run::<common::Pick<Take<SAYS>, 5, 2>, _>(5, DEPTH, |t| {
        t.fill(5);
        for row in 0..5 {
            t.peer(row).say(&[row as u8; 32 * SIZE]);
        }
        t.lab.pass();
        drop(t.lab.net.seen());
        for _ in 1..25 {
            t.lab.pass();
        }
        use dope_test::play::Seen;
        let seen = t.lab.net.seen();
        assert!(!seen.iter().any(|(_, seen)| *seen == Seen::Dry), "{seen:?}");
        assert_eq!(
            t.lab.work.host.0,
            [10 * SIZE; 5],
            "somebody was before his turn"
        );
    });
}

#[test]
fn silent() {
    asks::<false, 4>();
    round::<false>();
}

#[test]
fn answered() {
    // one less: four answers are submitted before a window returns
    asks::<true, 3>();
    round::<true>();
}

/// one large body beside seven rows that send in every pass: two windows, every fourth pass is its
#[test]
fn large() {
    common::run::<common::Pick<Take<false>, 8, 2>, _>(8, DEPTH, |t| {
        for _ in 0..8 {
            use std::net::SocketAddr;
            t.come(Some(SocketAddr::from(([10, 0, 0, 1], 1))));
        }
        t.peer(0).say(&[0; 64 * SIZE]);
        for _ in 0..40 {
            for row in 1..8 {
                t.peer(row).say(&[1]);
            }
            t.lab.pass();
        }
        let count = t.lab.work.host.0[0] / SIZE;
        assert!(count >= 9, "{count} windows in 40 passes");
    });
}
