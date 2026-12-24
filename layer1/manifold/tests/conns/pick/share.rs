use crate::common;
use dope::queue;
use dope_manifold::{conn, io};
use dope_sys::ring;
use dope_test::play;
use o3::data::bytes;

const DEPTH: [ring::Depth; 2] = [ring::Depth::fixed::<4096>(); 2];
const PAGE: usize = 16 << 10;
const FILE: usize = 300_000;
/// what rows that continue may send or receive in one pass
const SHARE: usize = 128 << 10;
static BYTES: [u8; FILE] = [b'm'; FILE];

type Pool = common::Pick<Much, 301, 256>;
type Own = common::Own<Much, true>;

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
    type Error = queue::Full;
    const RX: usize = PAGE;
    const TX: usize = PAGE;
    const DUPLEX: bool = true;
    const FIRST: bool = false;

    fn open(_: &mut Self::Host, _: &mut (), _: io::Origin) -> Self {
        Self::default()
    }

    fn turn<'w, O: io::Out<'w, Self::Load>>(
        &mut self,
        io::Turn { host, io: wire, .. }: io::Turn<'_, 'w, 'd, Self, O>,
    ) -> Result<io::Pause, queue::Full> {
        use dope_manifold::io::Step;
        let input = &mut wire.input;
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
            let count = wire.out.space().pour(&BYTES[..(*left).min(PAGE)]);
            if count == 0 {
                return Ok(wire.out.tide().full().into());
            }
            *left -= count;
        }
        while self.files != 0 {
            use dope_manifold::io::Text;
            let rest = self.rest.get_or_insert_with(|| (&BYTES[..]).into());
            if let Err(step) = wire.out.send(Text::Load(rest)) {
                return Ok(step.into());
            }
            self.rest = None;
            self.files -= 1;
        }
        Ok(Step::Rest.into())
    }
}

/// what a row was sent since the last look; a send that flies is taken whole
fn sent<'d, K: conn::Kind<'d, Protocol = Much>>(t: &common::Game<'_, 'd, K>, row: u32) -> usize {
    let sent = t.peer(row).got().len();
    if t.peer(row).is_flying(play::What::Send) {
        return sent + t.peer(row).sent(usize::MAX).len();
    }
    sent
}

/// `count` passes; returns what each of the first 300 rows was sent
fn passes<'d, K>(t: &mut common::Game<'_, 'd, K>, count: usize) -> [usize; 300]
where
    K: conn::Kind<'d, Protocol = Much>,
{
    let mut all = [0; 300];
    for _ in 0..count {
        t.lab.pass();
        for (row, all) in all.iter_mut().enumerate() {
            *all += sent(t, row as u32);
        }
    }
    all
}

/// asks for row 300 and is answered in one pass; returns what the others were sent in it
fn guest<'d, K: conn::Kind<'d, Protocol = Much>>(t: &mut common::Game<'_, 'd, K>) -> usize {
    t.peer(300).say(b"x");
    let others = passes(t, 1);
    assert_eq!(sent(t, 300), 1, "he waits");
    others.iter().sum()
}

/// a request beside rows that write on waits for one share, and they continue in turn
fn writes<K>(letter: u8, size: usize, rows: u32)
where
    K: for<'d> conn::Kind<'d, Protocol = Much, Door = conn::Listen<'d, common::Gauge, 1>>,
{
    common::run::<K, _>(301, DEPTH, |t| {
        t.fill(301);
        for row in 0..rows {
            t.peer(row).say(&[letter]);
        }
        passes(t, 20);
        let before = guest(t);
        assert!(
            before < SHARE + size,
            "{before} bytes of others before a new request"
        );
        let rounds = rows as usize / SHARE.div_ceil(size) + 1;
        let all = passes(t, 2 * rounds);
        let all = &all[..rows as usize];
        let (least, most) = (all.iter().min(), all.iter().max());
        assert!(
            least > Some(&0) && most <= least.map(|n| n + 2 * size).as_ref(),
            "{least:?} to {most:?}"
        );
    });
}

#[test]
fn pages() {
    writes::<Pool>(b'm', PAGE, 300);
    writes::<Own>(b'm', PAGE, 300);
}

#[test]
fn files() {
    writes::<Pool>(b'f', FILE, 40);
    writes::<Own>(b'f', FILE, 40);
}

/// a request beside 300 rows whose peers send without a pause waits for one share of input
fn reads<K>()
where
    K: for<'d> conn::Kind<'d, Protocol = Much, Door = conn::Listen<'d, common::Gauge, 1>>,
{
    common::run::<K, _>(301, DEPTH, |t| {
        t.fill(301);
        for row in 0..300 {
            t.peer(row).say(&[b'u'; 6 * PAGE]);
        }
        passes(t, 3);
        let before = t.lab.work.host.0;
        guest(t);
        let count = t.lab.work.host.0 - before;
        assert!(count <= SHARE, "{count} bytes of others before a request");
        passes(t, 300 * 6 / 8);
        assert_eq!(t.lab.work.host.0, 300 * 6 * PAGE);
    });
}

#[test]
fn windows() {
    reads::<Pool>();
}

#[test]
fn own() {
    reads::<Own>();
}

/// rows whose sends are cut in every pass leave turns to those that write on
#[test]
fn cuts() {
    common::run::<Pool, _>(301, DEPTH, |t| {
        t.fill(301);
        for row in 0..80 {
            t.peer(row).bytes(b"m");
        }
        let mut all = [0; 80];
        for _ in 0..200 {
            for row in 0..40 {
                if t.peer(row).is_flying(play::What::Send) {
                    all[row as usize] += t.peer(row).sent(PAGE).len();
                }
                t.peer(row).space(Some(PAGE / 2));
            }
            t.lab.pass();
        }
        for (row, all) in all.iter_mut().enumerate() {
            *all += sent(t, row as u32);
        }
        let (cut, whole) = all.split_at(40);
        assert!(cut.iter().all(|&n| n >= 8 * PAGE), "cut: {cut:?}");
        assert!(whole.iter().all(|&n| n >= 8 * PAGE), "whole: {whole:?}");
    });
}
