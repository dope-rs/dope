use crate::common;
use dope_manifold::io;
use dope_sys::ring;
use o3::data::bytes;

const DEPTH: [ring::Depth; 2] = [ring::Depth::fixed::<4096>(); 2];
const PAGE: usize = 16 << 10;
const FILE: usize = 300_000;
/// what rows that continue may send or receive in one pass
const SHARE: usize = 128 << 10;
static BYTES: [u8; FILE] = [b'm'; FILE];

type Kind = common::Pick<Much, 301, 256>;
type Game<'a, 'd> = common::Game<'a, 'd, Kind>;

/// answers `m` with pages, `f` with files sent from their own memory, `x` with one byte; only counts `u`
#[derive(Default)]
struct Much {
    letters: usize,
    pages: usize,
    files: usize,
    rest: Option<bytes::Rest<&'static [u8]>>,
}

impl<'d> io::Protocol<'d> for Much {
    type Host = common::Host<usize>;
    type Hold = ();
    type Work = ();
    type Load = &'static [u8];
    type Error = io::Why;
    const RX: usize = PAGE;
    const TX: usize = PAGE;
    const DUPLEX: bool = true;
    const FIRST: bool = false;

    fn open(_: &mut Self::Host, _: &mut (), _: io::Origin) -> Self {
        Self::default()
    }

    fn turn<I: io::Io<'d, Peer = (), Load = Self::Load>>(
        &mut self,
        io::Turn {
            host, io: mut wire, ..
        }: io::Turn<'_, 'd, Self, I>,
    ) -> Result<io::Answer<I>, io::Why> {
        let mut input = wire.input();
        let count = input.bytes().len();
        for &mut letter in input.take(count).into_iter().flatten() {
            match letter {
                b'm' => self.pages += 1000 * PAGE,
                b'f' => self.files += 100,
                b'x' => self.letters += 1,
                _ => host.0 += 1,
            }
        }
        while self.letters + self.pages != 0 {
            let left = if self.letters == 0 {
                &mut self.pages
            } else {
                &mut self.letters
            };
            match wire.space().pour(&BYTES[..(*left).min(PAGE)]) {
                Ok(count) => *left -= count,
                Err(stall) => return Ok(wire.again(stall)),
            }
        }
        while self.files != 0 {
            let rest = self.rest.get_or_insert_with(|| (&BYTES[..]).into());
            if let Err(stall) = wire.carry((), rest) {
                return Ok(wire.again(stall));
            }
            self.rest = None;
            self.files -= 1;
        }
        Ok(wire.rest())
    }
}

/// what the first `count` rows were sent since the last look
fn sent(t: &Game<'_, '_>, count: u32) -> Vec<usize> {
    let sent = (0..count).map(|row| t.peer(row).got().len());
    sent.collect()
}

/// passes until row 300 has its byte
fn guest(t: &mut Game<'_, '_>) -> usize {
    t.peer(300).say(b"x");
    for pass in 1..10 {
        t.lab.pass();
        if !t.peer(300).got().is_empty() {
            return pass;
        }
    }
    panic!("never answered");
}

/// a request beside 300 rows that write on waits for one share, and they continue in turn
fn writes(letter: u8, size: usize) {
    common::run::<Kind, _>(301, DEPTH, |t| {
        t.fill(301);
        for row in 0..300 {
            t.peer(row).say(&[letter]);
        }
        for _ in 0..20 {
            t.lab.pass();
        }
        sent(t, 300);
        assert_eq!(guest(t), 1);
        let before = sent(t, 300).iter().sum::<usize>();
        assert!(
            before < SHARE + size,
            "{before} bytes of others before a new request"
        );
        let rounds = 300 / SHARE.div_ceil(size) + 1;
        for _ in 0..2 * rounds {
            t.lab.pass();
        }
        let all = sent(t, 300);
        let (least, most) = (all.iter().min(), all.iter().max());
        assert!(
            least > Some(&0) && most <= least.map(|n| n + 2 * size).as_ref(),
            "{least:?} to {most:?}"
        );
    });
}

#[test]
fn pages() {
    writes(b'm', PAGE);
}

#[test]
fn files() {
    writes(b'f', FILE);
}

/// a request beside 300 rows whose peers send without a pause waits for one share of windows
#[test]
fn reads() {
    common::run::<Kind, _>(301, DEPTH, |t| {
        t.fill(301);
        for row in 0..300 {
            t.peer(row).say(&[b'u'; 6 * PAGE]);
        }
        for _ in 0..3 {
            t.lab.pass();
        }
        let before = t.lab.work.host.0;
        assert_eq!(guest(t), 1);
        let count = t.lab.work.host.0 - before;
        assert!(count <= SHARE, "{count} bytes of others before a request");
        for _ in 0..300 * 6 / 8 {
            t.lab.pass();
        }
        assert_eq!(t.lab.work.host.0, 300 * 6 * PAGE);
    });
}

/// rows whose sends are cut in every pass leave turns to those that write on
#[test]
fn cuts() {
    common::run::<Kind, _>(301, DEPTH, |t| {
        t.fill(301);
        for row in 0..80 {
            t.peer(row).bytes(b"m");
        }
        let mut all = [0; 80];
        for _ in 0..200 {
            for row in 0..40 {
                use dope_test::play::What;
                if t.peer(row).is_flying(What::Send) {
                    all[row as usize] += t.peer(row).sent(PAGE).len();
                }
                t.peer(row).space(Some(PAGE / 2));
            }
            t.lab.pass();
        }
        for (all, sent) in all.iter_mut().zip(sent(t, 80)) {
            *all += sent;
        }
        let (cut, whole) = all.split_at(40);
        assert!(cut.iter().all(|&n| n >= 8 * PAGE), "cut: {cut:?}");
        assert!(whole.iter().all(|&n| n >= 8 * PAGE), "whole: {whole:?}");
    });
}
