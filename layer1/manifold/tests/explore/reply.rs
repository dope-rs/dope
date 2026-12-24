use crate::{
    conn, io, log,
    worker::{
        self,
        tcp::{self, serve},
    },
};
use dope::timer;
use dope_test::play;
use std::{cell, fmt};

thread_local! {
    static WARNED: cell::RefCell<Vec<String>> = const { cell::RefCell::new(Vec::new()) };
}

enum Told {}

impl log::Log for Told {
    fn error(text: fmt::Arguments<'_>) {
        panic!("{text}")
    }

    fn warn(text: fmt::Arguments<'_>) {
        WARNED.with_borrow_mut(|lines| lines.push(text.to_string()));
    }

    fn info(_: fmt::Arguments<'_>) {}
}

/// answers each line with `SIZE` bytes, and records what it is asked
struct Lines<const SIZE: usize>(Vec<Vec<u8>>);

impl<const SIZE: usize> worker::Host for Lines<SIZE> {
    type Log = Told;
}

impl<const SIZE: usize> dope::Service for Lines<SIZE> {
    type Io = tcp::Listener;

    fn serve<'a>(&'a mut self, (bytes, reply): (&'a [u8], tcp::Reply<'a>)) -> tcp::Result<'a> {
        self.0.push(bytes.to_vec());
        match bytes.iter().position(|&byte| byte == b'\n') {
            Some(end) => {
                use std::num::NonZeroUsize;
                let count = NonZeroUsize::MIN.saturating_add(end);
                reply.prefix(count, &[bytes[0]; SIZE])
            }
            None => reply.wait(),
        }
    }
}

type Kind<const SIZE: usize> = serve::Serve<Lines<SIZE>, io::Public>;
type Rows<'d, const SIZE: usize> = conn::Conns<'d, Kind<SIZE>, worker::Zero>;

/// `dope_test::play::Lab` runs kinds of the library, this one those of its source
struct Lab<'r, 'd, const SIZE: usize> {
    work: worker::Worker<'r, 'd, Rows<'d, SIZE>, play::Engine>,
    net: play::Net,
    now: timer::Tick,
}

impl<const SIZE: usize> Lab<'_, '_, SIZE> {
    fn pass(&mut self) -> timer::Due {
        use crate::chore::Idle;
        use std::ops::ControlFlow;
        if self.net.is_told() {
            self.work.ring.enter(self.now, timer::Due::PAST);
        }
        let mut idle = Idle::NEW;
        let ControlFlow::Continue(due) = self.work.step(self.now, &mut idle).expect("step");
        self.work.ring.enter(self.now, timer::Due::PAST);
        due
    }

    fn calm(&mut self) {
        for _ in 0..100 {
            if self.pass().is_past(self.now) || self.net.is_told() {
                continue;
            }
            use dope::queue::Zero;
            if self.work.ring.batch::<Zero>().front().is_none() {
                return;
            }
        }
        panic!("the worker never rests");
    }

    fn peer(&self) -> play::Slot<'_> {
        self.net.at(2)
    }
}

struct Stock<const SIZE: usize>(conn::Rooms, conn::Purse);

impl<const SIZE: usize> dope_test::Stock for Stock<SIZE> {
    type Bed<'d> = conn::Bed<'d, Kind<SIZE>, worker::Zero>;
}

fn run<const SIZE: usize>(test: impl FnOnce(&mut Lab<'_, '_, SIZE>)) {
    use dope_sys::ring::{Depth, Plan};
    use dope_test::Stock as _;
    use std::num::NonZeroU32;
    let one = NonZeroU32::MIN;
    let plan = Plan {
        entries: Depth::fixed::<16>(),
        returns: Depth::fixed::<32>(),
        files: one.saturating_add(2),
    };
    let net = play::Net::new();
    let rooms = conn::Rooms::new::<Kind<SIZE>>(one).expect("rooms");
    use crate::search::{WIDE, purse};
    Stock::<SIZE>(rooms, purse(WIDE)).open::<play::Engine, _>(&plan, |site| {
        let port = site.ring.files(1).expect("port").at(0);
        use crate::conn::Listen;
        let Stock(rooms, purse) = site.store;
        let door = Listen::new([(port, 1)], (), purse);
        let mut host = Lines(Vec::new());
        let kinds = rooms.mount(site.bed, site.ring, door, &mut host);
        let work = worker::Worker {
            ring: site.ring,
            bell: site.bell,
            kinds: kinds.expect("rows"),
            host,
        };
        let mut t = Lab {
            work,
            net,
            now: dope_test::Clock::tick(0),
        };
        t.pass();
        t.peer().come(None);
        t.calm();
        test(&mut t);
    });
}

/// all that the peer gets, `most` bytes at a time
fn hear<const SIZE: usize>(t: &mut Lab<'_, '_, SIZE>, most: usize) -> Vec<u8> {
    let mut heard = Vec::new();
    for _ in 0..200 {
        heard.extend(t.peer().got());
        if t.peer().is_flying(play::What::Send) {
            heard.extend(t.peer().sent(most));
        }
        t.pass();
    }
    heard
}

/// sixteen lines, together or one per landing, to a peer that reads or does not
#[test]
fn once() {
    for (room, parts) in [(None, 1), (None, 16), (Some(0), 1), (Some(0), 16)] {
        run::<5_000>(|t| {
            t.peer().space(room);
            let lines: Vec<u8> = (b'a'..=b'p').flat_map(|name| [name, b'\n']).collect();
            for part in lines.chunks(lines.len() / parts) {
                t.peer().bytes(part);
                t.pass();
            }
            let heard = hear(t, 9_999);
            let want: Vec<u8> = (b'a'..=b'p').flat_map(|name| [name; 5_000]).collect();
            assert!(heard == want, "{room:?} {parts}: {} bytes", heard.len());
            let asked = &t.work.host.0;
            assert_eq!(asked.len(), 16, "{room:?} {parts}");
        });
    }
}

/// a line that arrives byte by byte is asked again with all of it, and answered once
#[test]
fn bytes() {
    run::<1>(|t| {
        for byte in b"abc\n" {
            t.peer().bytes(&[*byte]);
            t.calm();
        }
        assert_eq!(t.peer().got(), b"a");
        assert_eq!(t.work.host.0, [&b"a"[..], b"ab", b"abc", b"abc\n"]);
    });
}

/// the peer closes behind half a line: in one landing or later, reading or not
#[test]
fn half() {
    for (together, room) in [
        (false, None),
        (true, None),
        (false, Some(0)),
        (true, Some(0)),
    ] {
        run::<5_000>(|t| {
            t.peer().space(room);
            t.peer().say(b"a\nb");
            if !together {
                t.pass();
            }
            t.peer().hush();
            assert_eq!(hear(t, 999), [b'a'; 5_000]);
            assert!(t.peer().is_flying(play::What::Accept));
            assert_eq!(t.work.host.0, [&b"a\nb"[..], b"b"]);
            assert!(WARNED.take().is_empty());
        });
    }
}

/// a line that never ends fills the buffer: the connection closes and the log says why
#[test]
fn long() {
    run::<1>(|t| {
        let mut count = 0;
        while !t.peer().is_flying(play::What::Accept) {
            let room = t.peer().room().min(20_000);
            count += room;
            t.peer().bytes(&vec![b'x'; room]);
            t.calm();
            assert!(count <= 65_536);
        }
        assert_eq!(count, 65_536);
        assert_eq!(t.work.host.0.len(), 4);
        assert_eq!(
            WARNED.take(),
            ["a connection is closed: its message is longer than 65536 bytes"]
        );
    });
}

/// half a line has the time of `Pace::READ`, however slowly bytes trickle in
#[test]
fn late() {
    run::<1>(|t| {
        for sec in 0..10 {
            t.now = dope_test::Clock::tick(sec * 1000);
            t.peer().bytes(b"x");
            t.calm();
        }
        t.now = dope_test::Clock::tick(10_000);
        t.calm();
        assert!(t.peer().is_flying(play::What::Accept));
        assert_eq!(t.work.host.0.len(), 10);
    });
}
