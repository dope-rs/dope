//! how wide the kernel holds a connection open, and what that costs its worker
use crate::common;
use dope::queue;
use dope_manifold::io;
use dope_test::play;

const PAGE: usize = 16 << 10;
const KB: u32 = 1 << 10;
/// the longest send that needs no room
const PIECE: usize = PAGE + 96;
static BYTES: [u8; 1 << 20] = [b'y'; 1 << 20];

/// what an exchange is: so many bytes up, so many down
#[derive(Clone, Copy, Default)]
struct Deal {
    up: usize,
    down: usize,
    /// the length of what comes is known
    is_told: bool,
    /// the answer is sent from its own memory
    is_load: bool,
}

/// takes `up` bytes and answers them, again and again
#[derive(Default)]
struct Talk {
    came: usize,
    said: usize,
}

impl<'d> io::Protocol<'d> for Talk {
    type Host = common::Host<Deal>;
    type Hold = ();
    type Work = ();
    type Load = &'static [u8];
    type Error = queue::Full;
    const RX: usize = PAGE;
    const TX: usize = (64 << 10) - 256;
    const DUPLEX: bool = false;
    const FIRST: bool = false;

    fn open(_: &mut Self::Host, _: &mut (), _: io::Origin) -> Self {
        Self::default()
    }

    fn turn<'w, O: io::Out<'w, Self::Load>>(
        &mut self,
        io::Turn { host, io: wire, .. }: io::Turn<'_, 'w, 'd, Self, O>,
    ) -> Result<io::Pause, queue::Full> {
        use dope_manifold::io::Step;
        let deal = host.0;
        while !wire.input.is_empty() || self.came == deal.up {
            let count = wire.input.bytes().len().min(deal.up - self.came);
            wire.input.take(count);
            self.came += count;
            if self.came < deal.up {
                if deal.is_told {
                    wire.seen.tell((deal.up - self.came) as u64);
                }
                return Ok(Step::Read.into());
            }
            let mut rest = BYTES[self.said..deal.down].into();
            let said = if deal.is_load {
                use dope_manifold::io::Text;
                wire.out.send(Text::Load(&mut rest))
            } else {
                let count = wire.out.space().pour(rest.as_ref());
                rest.take(count);
                let is_full = !rest.as_ref().is_empty();
                is_full.then(|| wire.out.tide().full()).map_or(Ok(()), Err)
            };
            self.said = deal.down - rest.as_ref().len();
            if let Err(step) = said {
                return Ok(step.into());
            }
            *self = Self::default();
        }
        Ok(Step::Rest.into())
    }
}

type Kind<const R: u32> = common::Pick<Talk, R, 4>;
type Game<'r, 'd, const R: u32 = 1> = common::Game<'r, 'd, Kind<R>>;

fn run<const R: u32>(pool: u64, deal: Deal, test: impl for<'r, 'd> FnOnce(&mut Game<'r, 'd, R>)) {
    use crate::{common::within, pick::DEPTH};
    use dope_test::play::Enter;
    within::<Enter, Kind<R>, _>((R, pool), DEPTH, |t| {
        t.lab.work.host.0 = deal;
        t.lab.net.watch();
        test(t);
    });
}

/// a guest over TCP, whose receives stand; nothing of it is in the trace
fn open<const R: u32>(t: &mut Game<'_, '_, R>) {
    use std::net::{Ipv4Addr, SocketAddr};
    t.come(Some(SocketAddr::from((Ipv4Addr::LOCALHOST, 1))));
    asked(t, &[]);
}

/// what the kernel was asked of row 0 since the last look: the words that begin so, and their numbers
fn asked<const R: u32>(t: &Game<'_, '_, R>, words: &[&str]) -> Vec<(String, u32)> {
    of::<R>(t, 0, words)
}

fn of<const R: u32>(t: &Game<'_, '_, R>, row: u32, words: &[&str]) -> Vec<(String, u32)> {
    let slot = format!(" {}:", row + 2);
    let mut found = Vec::new();
    for line in t.lab.net.trace() {
        for ask in line.split(", ") {
            if let Some((word, rest)) = ask.split_once(&slot)
                && words.contains(&word)
            {
                let size = rest.split(' ').next().expect("a number");
                found.push((word.to_owned(), size.parse().expect("a number")));
            }
        }
    }
    found
}

fn said(words: &[(&str, u32)]) -> Vec<(String, u32)> {
    words
        .iter()
        .map(|&(word, n)| (word.to_owned(), n))
        .collect()
}

/// the peer sends as much as its window lets it, once in `trip` ms; returns the windows, one for each trip
fn upload(t: &mut Game<'_, '_>, mut left: usize, trip: u64, now: &mut u64) -> Vec<u32> {
    let mut window = 8 * KB;
    let mut windows = Vec::new();
    asked(t, &[]);
    while left != 0 {
        windows.push(window / KB);
        let mut burst = left.min(window as usize);
        left -= burst;
        while burst != 0 {
            let count = burst.min(t.peer(0).room());
            assert_ne!(count, 0, "nobody hears him");
            t.peer(0).bytes(&BYTES[..count]);
            t.lab.pass();
            burst -= count;
        }
        for pair in asked(t, &["come", "open"]).chunks(2) {
            let size = pair[0].1;
            assert_eq!(pair, said(&[("come", size), ("open", 2 * size)]));
            window = size;
        }
        *now += trip;
        t.lab.time(*now);
        t.lab.pass();
    }
    windows
}

/// who sends more than goes well through the first window has a wide one at once, whether he says how much or not
#[test]
fn ups() {
    for (is_told, trip, first) in [
        (true, 50, &[8, 64, 128, 256][..]),
        (false, 50, &[8, 64, 128, 256]),
        (true, 1, &[8, 64, 128, 256]),
    ] {
        let up = 8 << 20;
        let deal = Deal {
            up,
            down: 2,
            is_told,
            ..Deal::default()
        };
        run::<1>(1 << 40, deal, |t| {
            open(t);
            let mut now = 0;
            let windows = upload(t, up, trip, &mut now);
            assert_eq!(windows[..first.len()], *first, "{windows:?}");
            assert_eq!(windows.iter().max(), Some(&4096), "{windows:?}");
            assert_eq!(t.peer(0).got(), b"yy");
            // it stays so for the next one
            let mut more = upload(t, up, trip, &mut now);
            assert!(asked(t, &["come", "open"]).is_empty(), "{more:?}");
            more.dedup();
            assert_eq!(more, [8], "no word about a window that is wide already");
            assert_eq!(t.peer(0).got(), b"yy");
        });
    }
}

/// a wide window is told once to each guest of a row, and the next one begins with a narrow one
#[test]
fn guests() {
    let deal = Deal {
        up: 200_000,
        ..Deal::default()
    };
    run::<1>(1 << 40, deal, |t| {
        for guest in 0..3 {
            open(t);
            t.peer(0).bytes(&BYTES[..3000]);
            t.lab.pass();
            assert!(asked(t, &["come", "open"]).is_empty(), "guest {guest}");
            for turn in 0..3 {
                t.peer(0).bytes(&BYTES[..4000]);
                t.lab.pass();
                let wide = [("come", 64 * KB), ("open", 128 * KB)];
                let whole = if turn == 0 { &wide[..] } else { &[] };
                assert_eq!(asked(t, &["come", "open"]), said(whole), "guest {guest}");
            }
            t.peer(0).fail(play::What::Pick, libc::ECONNRESET);
            t.lab.calm();
        }
    });
}

/// who sends little, or no faster through a wider window, keeps the one he has
#[test]
fn chat() {
    let deal = Deal {
        up: usize::MAX,
        ..Deal::default()
    };
    // bytes each ms: too slow for a second window, or for a third
    for (size, most) in [(7, &[][..]), (100, &[("come", 16 * KB), ("open", 32 * KB)])] {
        run::<1>(1 << 40, deal, |t| {
            open(t);
            for ms in 1..3000 {
                t.lab.time(ms);
                t.peer(0).bytes(&BYTES[..size]);
                t.lab.pass();
            }
            assert_eq!(asked(t, &["come", "open"]), said(most), "{size} each ms");
        });
    }
}

/// one after the other, whole requests in one connection, however fast: nobody asks for anything
#[test]
fn asks() {
    let deal = Deal {
        up: 100,
        down: 100,
        ..Deal::default()
    };
    run::<1>(1 << 40, deal, |t| {
        open(t);
        for ms in 0..500 {
            use crate::pick::count;
            t.lab.time(ms);
            // sixteen, the last of them cut
            t.peer(0).bytes(&BYTES[..1550]);
            t.lab.pass();
            t.peer(0).bytes(&BYTES[..50]);
            assert_eq!(count(&mut t.lab).allocs, 0);
        }
        assert!(asked(t, &["come", "open", "gone"]).is_empty());
        assert_eq!(t.peer(0).got().len(), 500 * 1600);
    });
}

/// a longer answer is sent whole; for one above 32 KB the kernel hears before it, once, how long its queue is
#[test]
fn downs() {
    for (down, queue) in [
        (PIECE, None),
        (PIECE + 1, None),
        (32_000, None),
        (40_000, Some(32)),
        (100_000, Some(64)),
        (300_000, Some(128)),
        (1 << 20, Some(128)),
    ] {
        let deal = Deal {
            up: 100,
            down,
            is_load: true,
            ..Deal::default()
        };
        run::<1>(1 << 40, deal, |t| {
            open(t);
            for turn in 0..3 {
                t.peer(0).bytes(&BYTES[..100]);
                t.lab.calm();
                let mut whole = Vec::new();
                if let Some(size) = queue.filter(|_| turn == 0) {
                    whole.push(("gone", size * KB));
                }
                whole.push(("now", down as u32));
                assert_eq!(asked(t, &["now", "send", "gone"]), said(&whole));
                assert_eq!(t.peer(0).got(), BYTES[..down]);
            }
        });
    }
}

/// a page that is written turn by turn: a piece first, then all the room there is
#[test]
fn pages() {
    let down = 200_000;
    let deal = Deal {
        up: 100,
        down,
        ..Deal::default()
    };
    run::<1>(1 << 40, deal, |t| {
        open(t);
        t.peer(0).bytes(&BYTES[..100]);
        t.lab.calm();
        let full = 64 * KB - 256;
        let last = down as u32 - PIECE as u32 - 2 * full;
        let all = [
            ("now", PIECE as u32),
            ("gone", 64 * KB),
            ("now", full),
            ("now", full),
            ("now", last),
        ];
        assert_eq!(asked(t, &["now", "send", "gone"]), said(&all));
        assert_eq!(t.peer(0).got(), BYTES[..down]);
    });
}

/// who has paid for a long answer gets the next one whole, and a turn that says nothing sends nothing
#[test]
fn again() {
    let deal = Deal {
        up: 100,
        down: 60_000,
        ..Deal::default()
    };
    run::<1>(1 << 40, deal, |t| {
        open(t);
        for turn in 0..3 {
            t.peer(0).bytes(&BYTES[..50]);
            t.lab.calm();
            assert!(asked(t, &["now", "send", "gone"]).is_empty());
            t.peer(0).bytes(&BYTES[..50]);
            t.lab.calm();
            let piece = PIECE as u32;
            let first = [("now", piece), ("gone", 64 * KB), ("now", 60_000 - piece)];
            let whole = if turn == 0 {
                &first[..]
            } else {
                &[("now", 60_000)]
            };
            assert_eq!(asked(t, &["now", "send", "gone"]), said(whole));
            assert_eq!(t.peer(0).got(), BYTES[..60_000]);
        }
    });
}

/// a send that finds no room gets a queue for a long one, and then for two
#[test]
fn shorts() {
    let deal = Deal {
        up: 100,
        down: 1000,
        ..Deal::default()
    };
    run::<1>(1 << 40, deal, |t| {
        open(t);
        for turn in 0..6 {
            t.peer(0).space(Some(10));
            t.peer(0).bytes(&BYTES[..100]);
            t.lab.calm();
            let mut whole = vec![("now", 1000)];
            if let Some(size) = [32, 64].get(turn) {
                whole.push(("gone", size * KB));
            }
            let mut seen = asked(t, &["now", "send", "gone"]);
            seen.retain(|(word, _)| word != "send");
            assert_eq!(seen, said(&whole));
            let mut got = t.peer(0).got();
            got.extend(t.peer(0).sent(usize::MAX));
            assert_eq!(got.len(), 1000);
            t.peer(0).space(None);
            t.lab.calm();
        }
    });
}

/// while its answer waits a row reads on, up to a bound, and nothing of it is lost
#[test]
fn beside() {
    let deal = Deal {
        up: 100,
        down: 200,
        ..Deal::default()
    };
    // with too little to lend it stops when its own page is full
    for (pool, most) in [(1 << 40, 1 << 20), (40 << 10, 0)] {
        run::<1>(pool, deal, |t| {
            open(t);
            t.peer(0).space(Some(0));
            t.peer(0).bytes(&BYTES[..100]);
            t.lab.calm();
            let mut came = 0;
            while t.peer(0).room() != 0 {
                let count = t.peer(0).room().min(1500);
                t.peer(0).bytes(&BYTES[..count]);
                t.lab.pass();
                came += count;
            }
            // what it has answered beside the first one is not kept
            assert!((most..=most + 4 * PAGE).contains(&came), "{came}");
            t.peer(0).space(None);
            let mut got = Vec::new();
            while t.peer(0).is_flying(play::What::Send) {
                got.extend(t.peer(0).sent(usize::MAX));
                t.lab.calm();
                got.extend(t.peer(0).got());
            }
            assert_eq!(got.len(), 200 * (1 + came / 100));
            assert_ne!(t.peer(0).room(), 0, "it hears again");
        });
    }
}

/// a worker that has nothing to lend: slow, never still
#[test]
fn poor() {
    let up = 1 << 20;
    for is_load in [true, false] {
        let deal = Deal {
            up,
            down: 100_000,
            is_told: true,
            is_load,
        };
        run::<1>(0, deal, |t| {
            open(t);
            let mut now = 0;
            let windows = upload(t, up, 1, &mut now);
            assert!(windows.iter().all(|&window| window == 8), "{windows:?}");
            let mut got = t.peer(0).got();
            while t.peer(0).is_flying(play::What::Send) {
                let held = t.peer(0).peek(play::What::Send).expect("a send");
                assert!(held.bytes.len() <= PIECE);
                got.extend(t.peer(0).sent(usize::MAX));
                t.lab.pass();
            }
            t.lab.calm();
            got.extend(t.peer(0).got());
            assert_eq!(got, BYTES[..100_000]);
            let asks = asked(t, &["now", "send", "gone"]);
            assert!(
                asks.iter().all(|(_, size)| *size as usize <= PIECE),
                "{asks:?}"
            );
        });
    }
}

/// what one guest had, the next one gets again: windows, queues, what was cut short
#[test]
fn homes() {
    // the widths of one guest are 112 and 176 KB, and a quarter of the pool is for widths
    let pool = 4 * (112 + 176) * u64::from(KB);
    let deal = Deal {
        up: 200_000,
        down: 100_000,
        is_told: true,
        is_load: true,
    };
    run::<1>(pool, deal, |t| {
        for guest in 0..50 {
            open(t);
            t.peer(0).bytes(&BYTES[..100]);
            t.lab.pass();
            let wide = [("come", 64 * KB), ("open", 128 * KB)];
            assert_eq!(asked(t, &["come", "open"]), said(&wide), "guest {guest}");
            if guest % 3 != 0 {
                let mut left = deal.up - 100;
                while left != 0 {
                    let count = left.min(t.peer(0).room());
                    t.peer(0).bytes(&BYTES[..count]);
                    left -= count;
                    if left == 0 {
                        // the peer takes a part, or nothing
                        t.peer(0).space(Some(guest % 2 * 500));
                    }
                    t.lab.pass();
                }
                t.lab.calm();
                let wide = said(&[("gone", 64 * KB)]);
                assert_eq!(asked(t, &["gone"]), wide, "guest {guest}");
                t.peer(0).fail(play::What::Send, libc::ECONNRESET);
            } else {
                t.peer(0).fail(play::What::Pick, libc::ECONNRESET);
            }
            t.lab.calm();
            t.peer(0).space(None);
            t.peer(0).got();
        }
    });
}

/// who rests gives his queue back when somebody else is refused, once his peer has taken all
#[test]
fn rests() {
    // enough for the widths of one, 112 and 176 KB
    let pool = 4 * (112 + 176) * u64::from(KB);
    let deal = Deal {
        up: 200_000,
        down: 100_000,
        is_told: true,
        is_load: true,
    };
    run::<2>(pool, deal, |t| {
        open(t);
        open(t);
        t.lab.net.late();
        send(t, 0, deal.up);
        assert_eq!(t.peer(0).got().len(), deal.down);
        let own = asked(t, &["come", "open", "gone"]);
        assert_eq!(own.len(), 3, "{own:?}");
        // too early, then too late, and at last the peer has all
        for (ms, left) in [(900, None), (1200, Some(7)), (1500, Some(0))] {
            t.lab.time(ms);
            send(t, 1, 100);
            assert!(of(t, 1, &["come"]).is_empty(), "{ms}");
            t.lab.pass();
            assert_eq!(t.peer(0).is_flying(play::What::Untaken), left.is_some());
            if let Some(left) = left {
                t.peer(0).answer(play::What::Untaken, left, 0);
                t.lab.pass();
                let back = asked(t, &["come", "open", "gone"]);
                let all = said(&[("gone", 2 * KB)]);
                assert_eq!(back, if left == 0 { all } else { Vec::new() });
            }
        }
        // what his queue held is room for a window
        send(t, 1, 100);
        assert_eq!(of(t, 1, &["come"]), said(&[("come", 64 * KB)]));
    });
}

/// a window that was told is owed for as long as its guest is here: at any time he may fill it with one train
#[test]
fn owed() {
    // enough for one window of 64 KB
    let pool = 4 * 112 * u64::from(KB);
    let deal = Deal {
        up: 200_000,
        down: 2,
        is_told: true,
        ..Deal::default()
    };
    run::<2>(pool, deal, |t| {
        open(t);
        open(t);
        t.lab.net.late();
        send(t, 0, deal.up);
        assert_eq!(t.peer(0).got(), b"yy");
        assert_eq!(of(t, 0, &["come"]), said(&[("come", 64 * KB)]));
        for ms in (1000..20_000).step_by(500) {
            t.lab.time(ms);
            send(t, 1, 100);
            // whatever the kernel holds of him now, it will take what he sends next
            if t.peer(0).is_flying(play::What::Untaken) {
                t.peer(0).answer(play::What::Untaken, 0, 0);
            }
            t.lab.pass();
            assert!(
                of(t, 1, &["come"]).is_empty(),
                "paid once, told twice: {ms}"
            );
        }
        t.peer(0).fail(play::What::Pick, libc::ECONNRESET);
        t.lab.pass();
        send(t, 1, 100);
        assert_eq!(of(t, 1, &["come"]), said(&[("come", 64 * KB)]));
    });
}

/// documents that come whole: one that does not go well through the first window brings the wide one, once
#[test]
fn half() {
    for (up, is_wide) in [(3328, false), (3329, true), (7800, true), (16_000, true)] {
        let deal = Deal {
            up,
            down: 100,
            ..Deal::default()
        };
        run::<1>(1 << 40, deal, |t| {
            open(t);
            for turn in 0..5 {
                t.lab.time(turn);
                send(t, 0, up);
                assert_eq!(t.peer(0).got().len(), 100);
                let wide = [("come", 64 * KB), ("open", 128 * KB)];
                let new = said(&wide[..if is_wide && turn == 0 { 2 } else { 0 }]);
                assert_eq!(asked(t, &["come", "open", "gone"]), new, "{up}, {turn}");
            }
        });
    }
}

fn send<const R: u32>(t: &mut Game<'_, '_, R>, row: u32, mut left: usize) {
    while left != 0 {
        let count = left.min(t.peer(row).room());
        t.peer(row).bytes(&BYTES[..count]);
        t.lab.pass();
        left -= count;
    }
}
