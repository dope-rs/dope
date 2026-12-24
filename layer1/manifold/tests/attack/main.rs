use dope::native;
use dope_manifold::{conn, io, worker};
use dope_sys::ring;
use std::{convert, marker, ops, os::unix, thread};

const ROWS: u32 = 6;
const TABLE: usize = 1 << 16;

/// flags of a question: how the answer is sent
const BELL: u8 = 1;
const LATE: u8 = 2;
const LOAD: u8 = 4;
const HEAD: u8 = 8;
const LAST: u8 = 16;

static BYTES: [u8; TABLE] = {
    let (mut bytes, mut word, mut at) = ([0; TABLE], 0x9e37_79b9_u32, 0);
    while at < TABLE {
        word ^= word << 13;
        word ^= word >> 17;
        word ^= word << 5;
        bytes[at] = word as u8;
        at += 1;
    }
    bytes
};

struct Shelf;

impl worker::Host for Shelf {
    type Log = ();
}

struct Owed {
    kind: u8,
    left: ops::Range<usize>,
    waits: bool,
}

/// answers with a piece of `BYTES`: at once, after a bell or a due; copied, lent, or both
struct Shop<const DUPLEX: bool> {
    owed: Option<Owed>,
    /// padding of the last question still to come
    skip: usize,
}

/// size of a question: flags, offset, length, padding
const ASK: usize = 6;

fn piece(seed: u8, size: u16) -> ops::Range<usize> {
    let from = usize::from(seed) * 17;
    from..from + usize::from(size)
}

impl<'d, const DUPLEX: bool> io::Protocol<'d> for Shop<DUPLEX> {
    type Host = Shelf;
    type Hold = ();
    type Work = ();
    type Load = &'d [u8];
    type Error = convert::Infallible;
    const RX: usize = 64;
    const TX: usize = 16_384;
    const DUPLEX: bool = DUPLEX;
    const FIRST: bool = false;

    fn open(_: &mut Shelf, _: &mut (), _: io::Origin) -> Self {
        Self {
            owed: None,
            skip: 0,
        }
    }

    /// nobody is sent away in the middle of what he asks for
    fn end(self, _: &mut Shelf, cause: io::Cause<Self::Error>) {
        let is_ours = matches!(cause, io::Cause::Late | io::Cause::Spare | io::Cause::Full);
        assert!(!is_ours, "{cause:?} owed {}", self.owed.is_some());
    }

    /// a due continues the answer that waits for it
    fn late(&mut self, _: Option<&mut ()>) -> ops::ControlFlow<()> {
        if self.owed.is_some() {
            ops::ControlFlow::Continue(())
        } else {
            ops::ControlFlow::Break(())
        }
    }

    fn turn<'w, O: io::Out<'w, Self::Load>>(
        &mut self,
        io::Turn { io: wire, .. }: io::Turn<'_, 'w, 'd, Self, O>,
    ) -> Result<io::Pause, Self::Error> {
        loop {
            if let Some(owed) = &mut self.owed {
                use std::mem::take;
                if take(&mut owed.waits) {
                    if owed.kind & LATE != 0 {
                        use dope::timer::Span;
                        let due = wire.seen.now.until(Span::ms(1));
                        return Ok(io::Step::Wait.by(due));
                    }
                    wire.seen.wake().wake();
                    return Ok(io::Step::Wait.into());
                }
                if let Err(step) = say(owed, &mut wire.out) {
                    return Ok(step.into());
                }
                let is_last = owed.kind & LAST != 0;
                self.owed = None;
                if is_last {
                    return Ok(io::Step::Close.into());
                }
            }
            if wire.units.spend().is_err() {
                return Ok(io::Step::Spent.into());
            }
            let input = &mut wire.input;
            let count = self.skip.min(input.bytes().len());
            self.skip -= count;
            let _ = input.take(count);
            let is_empty = input.is_empty();
            let ask = input.take(ASK).and_then(|ask| ask.first_chunk().copied());
            let Some([kind, seed, high, low, more, less]) = ask else {
                let step = if wire.seen.ended {
                    io::Step::Close
                } else if is_empty && self.skip == 0 {
                    io::Step::Rest
                } else {
                    io::Step::Read
                };
                return Ok(step.into());
            };
            self.skip = u16::from_be_bytes([more, less]).into();
            self.owed = Some(Owed {
                kind,
                left: piece(seed, u16::from_be_bytes([high, low])),
                waits: kind & (BELL | LATE) != 0,
            });
        }
    }
}

fn say<'w, 'd>(
    Owed { kind, left, .. }: &mut Owed,
    out: &mut impl io::Out<'w, &'d [u8]>,
) -> Result<(), io::Step> {
    while left.start < left.end {
        use dope_manifold::io::Text;
        let mut most = left.len();
        if *kind & HEAD != 0 {
            *kind ^= HEAD | LOAD;
            most = most.min(100);
        }
        let part = left.start..left.start + most;
        if *kind & LOAD != 0 {
            use o3::data::bytes::Rest;
            let mut load = Rest::from(&BYTES[part]);
            out.send(Text::Load(&mut load))?;
            left.start += most;
        } else {
            let mut count = 0;
            let gone = out.send(Text::Bytes(&BYTES[part], &mut count));
            left.start += count;
            gone?;
        }
    }
    Ok(())
}

/// rows with either intake, at most `CUT` completions per pass
struct Rows<I, const DUPLEX: bool, const CUT: u32>(marker::PhantomData<I>);

impl<I, const DUPLEX: bool, const CUT: u32> io::Pace for Rows<I, DUPLEX, CUT> {
    const LAND: u32 = CUT;
}

impl<'d, I: conn::Intake, const DUPLEX: bool, const CUT: u32> conn::Kind<'d>
    for Rows<I, DUPLEX, CUT>
{
    type Protocol = Shop<DUPLEX>;
    type Intake = I;
    type Pace = Self;
    type Door = conn::Listen<'d, (), 1>;
    const BESIDE: bool = DUPLEX;
}

struct Stock<K>(conn::Rooms, marker::PhantomData<fn(K)>);

impl<K: for<'d> conn::Kind<'d>> dope_test::Stock for Stock<K> {
    type Bed<'d>
        = conn::Bed<'d, K, worker::Zero>
    where
        Self: 'd;
}

fn serve<K, E, const DUPLEX: bool>(
    port: std::net::TcpListener,
    stop: unix::net::UnixStream,
    [entries, returns]: [ring::Depth; 2],
) where
    K: for<'d> conn::Kind<'d, Protocol = Shop<DUPLEX>, Door = conn::Listen<'d, (), 1>>,
    E: ring::raw::Kernel,
{
    use dope_sys::ring::Plan;
    use dope_test::Stock as _;
    use std::num::NonZeroU32;
    let rows = NonZeroU32::new(ROWS).expect("rows");
    let plan = Plan {
        entries,
        returns,
        files: rows.saturating_add(3),
    };
    let rooms = conn::Rooms::new::<K>(rows).expect("rooms");
    Stock::<K>(rooms, marker::PhantomData).open::<E, _>(&plan, |site| {
        use dope_manifold::worker::Worker;
        use std::os::fd::AsFd as _;
        let slot = site.ring.files(1).expect("port").at(0);
        site.ring.install(slot, port.as_fd()).expect("install");
        let door = conn::Listen::new([(slot, 4)], (), site.purse);
        let mut host = Shelf;
        let kinds = site.store.0.mount(site.bed, site.ring, door, &mut host);
        let mut work = Worker {
            ring: site.ring,
            bell: site.bell,
            kinds: kinds.expect("rows"),
            host,
        };
        work.watch(&stop).expect("watch");
        work.run();
    });
}

/// how a client ends
#[derive(Clone, Copy, Debug)]
enum Way {
    /// shuts down after its last question
    Hush,
    /// asks the server to close with its last question
    Last,
    /// drops the connection midway
    Break,
}

/// reads, retried after signals
fn hear(peer: &mut std::net::TcpStream, room: &mut [u8], who: impl Fn() -> String) -> usize {
    loop {
        use std::io::{ErrorKind, Read as _};
        match peer.read(room) {
            Err(cause) if cause.kind() == ErrorKind::Interrupted => {}
            Err(cause) => panic!("{}: {cause}", who()),
            Ok(count) => return count,
        }
    }
}

/// questions of a client
const COUNT: usize = 60;

/// pipelines all questions and reads slowly; the answers must match byte by byte
fn guest(at: std::net::SocketAddr, seed: u64, crumb: usize) {
    use dope_test::Dice;
    use std::{io::Write as _, time::Duration};
    let mut dice = Dice(seed | 1);
    let way = dice.pick(&[Way::Hush, Way::Last, Way::Break]);
    let mut asks: Vec<[u8; ASK]> = (0..COUNT)
        .map(|_| {
            let how = dice.pick(&[0, BELL, BELL, LATE]);
            let what = dice.pick(&[0, LOAD, HEAD]);
            let most = dice.pick(&[3, 200, 5_000, 15_000, 40_000]);
            let [high, low] = (1 + dice.roll(most) as u16).to_be_bytes();
            let [more, less] = dice.pick(&[0, 1, 58, 122, 300, 700_u16]).to_be_bytes();
            [how | what, dice.word() as u8, high, low, more, less]
        })
        .collect();
    if let Way::Last = way {
        asks[COUNT - 1][0] |= LAST;
    }
    let want: Vec<u8> = asks
        .iter()
        .flat_map(|&[_, seed, high, low, ..]| &BYTES[piece(seed, u16::from_be_bytes([high, low]))])
        .copied()
        .collect();
    let stop = match way {
        Way::Break => dice.roll(want.len()),
        _ => want.len(),
    };
    let mut hears = std::net::TcpStream::connect(at).expect("connect");
    hears.set_nodelay(true).expect("no delay");
    let limit = Duration::from_secs(60);
    hears.set_read_timeout(Some(limit)).expect("a limit");
    let mut speaks = hears.try_clone().expect("the other hand");
    thread::scope(|scope| {
        use std::net::Shutdown;
        let mut words = Vec::new();
        for ask in &asks {
            let [.., more, less] = *ask;
            words.extend(ask);
            words.resize(
                words.len() + usize::from(u16::from_be_bytes([more, less])),
                0,
            );
        }
        let pause = dice.is_hit(50);
        scope.spawn(move || {
            for part in words.chunks(if pause { crumb } else { 4096 }) {
                if speaks.write_all(part).is_err() {
                    return;
                }
                if pause {
                    thread::sleep(Duration::from_micros(50));
                }
            }
            if let Way::Hush = way {
                speaks.shutdown(Shutdown::Write).expect("hung up");
            }
        });
        let (mut heard, mut room) = (0, [0; 9000]);
        while heard < stop {
            let most = 1 + dice.roll(room.len());
            let count = hear(&mut hears, &mut room[..most], || {
                format!("{way:?} {seed}, {heard} of {} heard", want.len())
            });
            assert_ne!(
                count,
                0,
                "{way:?} {seed}: the end behind {heard} of {}",
                want.len()
            );
            let more = &want[heard..want.len().min(heard + count)];
            assert_eq!(more.len(), count, "{way:?} {seed}: too much behind {heard}");
            if let Some(at) = (0..count).find(|&at| more[at] != room[at]) {
                panic!(
                    "{way:?} {seed}: a false byte at {} of {}",
                    heard + at,
                    want.len()
                );
            }
            heard += count;
            if dice.is_hit(8) {
                thread::sleep(Duration::from_millis(1));
            }
        }
        match way {
            Way::Break => {
                use dope_sys::socket::option::Kind;
                Kind::reset(&hears).expect("a break");
                hears.shutdown(Shutdown::Both).expect("broken off");
            }
            _ => assert_eq!(
                hear(&mut hears, &mut room, || format!(
                    "{way:?} {seed}, all heard"
                )),
                0,
                "{way:?} {seed}"
            ),
        }
    });
}

fn attack<K, E, const DUPLEX: bool>(depth: [ring::Depth; 2], seed: u64, crumb: usize)
where
    K: for<'d> conn::Kind<'d, Protocol = Shop<DUPLEX>, Door = conn::Listen<'d, (), 1>>,
    E: ring::raw::Kernel,
{
    use dope_test::Server;
    let port = Server::door();
    let at = port.local_addr().expect("address");
    let (watch, stop) = unix::net::UnixStream::pair().expect("a pair");
    thread::scope(move |scope| {
        let watch = watch;
        let worker = scope.spawn(move || serve::<K, E, DUPLEX>(port, stop, depth));
        thread::scope(|scope| {
            for id in 0..2 * u64::from(ROWS) {
                scope.spawn(move || guest(at, seed ^ (id << 32 | 0x5bd1), crumb));
            }
        });
        drop(watch);
        worker.join().expect("a worker that ends");
    });
}

fn both<E: ring::raw::Kernel, const DUPLEX: bool>(depth: [ring::Depth; 2]) {
    use dope_manifold::conn::{Own, Pick};
    const ALL: u32 = u32::MAX;
    attack::<Rows<Pick<ROWS, 2>, DUPLEX, ALL>, E, DUPLEX>(depth, 0x11, 97);
    attack::<Rows<Pick<ROWS, 8>, DUPLEX, ALL>, E, DUPLEX>(depth, 0x22, 97);
    // an own page reads nothing while its answer waits, so crumbs would fill the kernel
    attack::<Rows<Own<ROWS>, DUPLEX, ALL>, E, DUPLEX>(depth, 0x33, 4096);
    attack::<Rows<Own<ROWS>, DUPLEX, 2>, E, DUPLEX>(depth, 0x44, 4096);
}

const WIDE: [ring::Depth; 2] = [ring::Depth::fixed::<256>(), ring::Depth::fixed::<512>()];

#[test]
fn plain() {
    const TIGHT: [ring::Depth; 2] = [ring::Depth::fixed::<8>(), ring::Depth::fixed::<16>()];
    for depth in [WIDE, TIGHT] {
        use dope::native::Engine;
        both::<Engine, false>(depth);
        both::<Engine, true>(depth);
    }
}

#[test]
fn look() {
    use dope::native::Look;
    both::<native::Polled<Look>, true>(WIDE);
}

#[test]
fn sleep() {
    use dope::native::Sleep;
    both::<native::Polled<Sleep>, true>(WIDE);
}
