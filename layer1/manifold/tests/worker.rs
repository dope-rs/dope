use dope::{native, queue, timer, wake};
use dope_manifold::{chore, conn, worker};
use dope_sys::ring;
use dope_test::Stock as _;
use std::{convert, io, ops, thread, time};

/// a real ring
fn real(test: impl for<'r, 'd> FnOnce(dope_test::Site<'r, 'd, (), native::Engine>)) {
    use dope_sys::ring::{Depth, Plan};
    use std::num::NonZeroU32;
    let plan = Plan {
        entries: Depth::fixed::<8>(),
        returns: Depth::fixed::<16>(),
        files: NonZeroU32::new(16).expect("files"),
    };
    ().open::<native::Engine, _>(&plan, test);
}

fn work<'r, 'd, T: worker::Kinds<'d, worker::Zero>>(
    site: dope_test::Site<'r, 'd, (), native::Engine>,
    kinds: T,
    host: T::Host,
) -> worker::Worker<'r, 'd, T> {
    worker::Worker {
        ring: site.ring,
        bell: site.bell,
        kinds,
        host,
    }
}

/// a pipe at its end: always readable
fn over() -> io::PipeReader {
    io::pipe().expect("pipe").0
}

/// drops the writer after `ms`; returns when
fn later(stop: io::PipeWriter, ms: u64) -> thread::JoinHandle<time::Instant> {
    use std::thread::spawn;
    spawn(move || {
        use std::time::Duration;
        thread::sleep(Duration::from_millis(ms));
        let at = time::Instant::now();
        drop(stop);
        at
    })
}

#[derive(Default)]
struct Desk {
    asked: bool,
    beats: u32,
    answers: Vec<(u8, u32)>,
}

impl worker::Host for Desk {
    type Log = ();
}

struct Lane<'d> {
    files: queue::Files<'d>,
    left: ops::Range<u32>,
    front: wake::Wake<'d>,
}

impl<'d> Lane<'d> {
    fn new(ring: &mut queue::Ring<'d>, list: &[&io::PipeReader], front: wake::Wake<'d>) -> Self {
        use std::os::fd::AsFd;
        let count = list.len() as u32;
        let files = ring.files(count).expect("files");
        for (at, end) in (0..).zip(list) {
            ring.install(files.at(at), end.as_fd()).expect("install");
        }
        Self {
            files,
            left: 0..count,
            front,
        }
    }
}

impl worker::Wide for Lane<'_> {
    type Own = Self;
    const WIDTH: u8 = 1;
    const BELLS: wake::Size = wake::Size::NONE;
    const NEED: u32 = 1;
    const MORE: u32 = 8;
}

impl<'d, N: worker::Nat> worker::Kinds<'d, N> for Lane<'d> {
    type Host = Desk;

    fn land<K: ring::raw::Kernel>(
        &mut self,
        batch: &mut queue::Batch<'_, 'd, queue::Three, K>,
        _: timer::Tick,
        host: &mut Desk,
        _: &'d wake::Bell,
    ) -> worker::Run {
        let Some((receipt, _)) = batch.once::<conn::At<N>, queue::Poll>() else {
            return worker::Run::None;
        };
        let (row, answer, _) = receipt.read();
        answer.expect("ready");
        host.answers.push((N::N, row));
        self.front.wake();
        worker::Run::Some
    }

    fn call<K: ring::raw::Kernel>(
        &mut self,
        _: timer::Tick,
        host: &mut Desk,
        ring: &mut queue::Ring<'d, K>,
        _: &'d wake::Bell,
    ) {
        assert!(host.asked);
        while !self.left.is_empty() {
            use dope::queue::One;
            let Ok(slots) = ring.room::<One>() else {
                return;
            };
            let row = self.left.next().expect("file");
            let _ = slots.ask::<queue::Poll, conn::At<N>>(self.files.at(row), row);
        }
    }
}

struct Asks(usize);

impl chore::Chore<'_> for Asks {
    type Host = Desk;
    type Work = ();
    type Out = ();

    fn turn(
        &mut self,
        _: &mut (),
        host: &mut Desk,
        _: timer::Tick,
        _: wake::Wake<'_>,
    ) -> ops::ControlFlow<(), timer::Due> {
        host.asked = true;
        if host.answers.len() < self.0 {
            ops::ControlFlow::Continue(timer::Due::NONE)
        } else {
            ops::ControlFlow::Break(())
        }
    }
}

struct Sink;

impl worker::Wide for Sink {
    type Own = Self;
    const WIDTH: u8 = 1;
    const BELLS: wake::Size = wake::Size::NONE;
    const NEED: u32 = 0;
    const MORE: u32 = 0;
}

impl<'d, N: worker::Nat> worker::Kinds<'d, N> for Sink {
    type Host = ();

    fn land<K: ring::raw::Kernel>(
        &mut self,
        batch: &mut queue::Batch<'_, 'd, queue::Three, K>,
        _: timer::Tick,
        _: &mut (),
        _: &'d wake::Bell,
    ) -> worker::Run {
        let Some((receipt, _)) = batch.once::<conn::At<N>, queue::Poll>() else {
            return worker::Run::None;
        };
        let _ = receipt.read();
        worker::Run::Some
    }
}

struct Passes(u32);

impl worker::Wide for Passes {
    type Own = Self;
    const WIDTH: u8 = 0;
    const BELLS: wake::Size = wake::Size::NONE;
    const NEED: u32 = 0;
    const MORE: u32 = 0;
}

impl<'d, N: worker::Nat> worker::Kinds<'d, N> for Passes {
    type Host = ();

    fn sweep<K: ring::raw::Kernel>(
        &mut self,
        _: timer::Tick,
        _: &mut (),
        _: &mut queue::Ring<'d, K>,
        _: &'d wake::Bell,
    ) {
        self.0 += 1;
    }
}

struct Sleeps {
    left: u32,
    begin: Option<timer::Tick>,
}

impl chore::Chore<'_> for Sleeps {
    type Host = ();
    type Work = ();
    type Out = ();

    fn turn(
        &mut self,
        _: &mut (),
        _: &mut (),
        now: timer::Tick,
        _: wake::Wake<'_>,
    ) -> ops::ControlFlow<(), timer::Due> {
        let delay = timer::Span::ms(4);
        if let Some(begin) = self.begin {
            assert!(now.since(begin) >= delay);
        }
        if self.left == 0 {
            return ops::ControlFlow::Break(());
        }
        self.left -= 1;
        self.begin = Some(now);
        ops::ControlFlow::Continue(now.after(delay))
    }
}

struct Beat;

impl chore::Chore<'_> for Beat {
    type Host = Desk;
    type Work = ();
    type Out = convert::Infallible;

    fn turn(
        &mut self,
        _: &mut (),
        host: &mut Desk,
        now: timer::Tick,
        _: wake::Wake<'_>,
    ) -> ops::ControlFlow<Self::Out, timer::Due> {
        host.beats += 1;
        ops::ControlFlow::Continue(now.after(timer::Span::ms(5)))
    }
}

struct Again(u32);

impl chore::Chore<'_> for Again {
    type Host = ();
    type Work = ();
    type Out = ();

    fn turn(
        &mut self,
        _: &mut (),
        _: &mut (),
        _: timer::Tick,
        wake: wake::Wake<'_>,
    ) -> ops::ControlFlow<(), timer::Due> {
        if self.0 == 0 {
            return ops::ControlFlow::Break(());
        }
        self.0 -= 1;
        wake.wake();
        ops::ControlFlow::Continue(timer::Due::NONE)
    }
}

#[test]
fn ask() {
    real(|site| {
        let mut host = Desk::default();
        let end = over();
        let kinds = (
            Lane::new(site.ring, &[&end], site.bell.wake(0)),
            Lane::new(site.ring, &[&end, &end], site.bell.wake(0)),
        );
        let mut front = chore::Chores::new(Asks(3), &mut host);
        let mut worker = work(site, kinds, host);
        worker.drive(&mut front).expect("answers");
        worker.host.answers.sort_unstable();
        assert_eq!(worker.host.answers, [(0, 0), (1, 0), (1, 1)]);
    });
}

#[test]
fn full() {
    real(|site| {
        let mut host = Desk::default();
        let (silent, _open) = io::pipe().expect("silent");
        let end = over();
        let mut list = [&silent; 9];
        list[8] = &end;
        let kinds = Lane::new(site.ring, &list, site.bell.wake(0));
        let mut front = chore::Chores::new(Asks(1), &mut host);
        let mut worker = work(site, kinds, host);
        worker.drive(&mut front).expect("full");
        assert_eq!(worker.host.answers, [(0, 8)]);
    });
}

#[test]
fn sleep() {
    real(|site| {
        let sleeps = Sleeps {
            left: 50,
            begin: None,
        };
        let mut worker = work(site, Passes(0), ());
        let mut front = chore::Chores::new(sleeps, &mut ());
        worker.drive(&mut front).expect("sleep");
        assert!((51..=54).contains(&worker.kinds.0));
    });
}

#[test]
fn stop() {
    real(|site| {
        let (end, stop) = io::pipe().expect("pipe");
        let told = later(stop, 30);
        let mut worker = work(site, Passes(0), ());
        worker.watch(end).expect("watch");
        worker.run();
        let seen = time::Instant::now();
        assert!(worker.kinds.0 <= 3);
        assert!(seen >= told.join().expect("stop"));
    });
}

#[test]
fn before() {
    real(|site| {
        use dope_manifold::chore::Idle;
        let mut worker = work(site, Sink, ());
        worker.watch(over()).expect("watch");
        let mut idle = Idle::NEW;
        let now = worker.ring.now();
        let rest = Ok(ops::ControlFlow::Continue(timer::Due::NONE));
        assert_eq!(worker.step(now, &mut idle), rest);
        worker.run();
    });
}

#[test]
fn beside() {
    real(|site| {
        use dope_manifold::worker::Stopped;
        let mut host = Desk::default();
        let (end, stop) = io::pipe().expect("pipe");
        let told = later(stop, 100);
        let (silent, _open) = io::pipe().expect("silent");
        let lane = Lane::new(site.ring, &[&silent], site.bell.wake(1));
        let kinds = (lane, chore::Chores::new(Beat, &mut host));
        let mut front = chore::Chores::new(Asks(1), &mut host);
        let mut worker = work(site, kinds, host);
        worker.watch(end).expect("watch");
        let begun = time::Instant::now();
        assert_eq!(worker.drive(&mut front), Err(Stopped));
        let most = 1 + begun.elapsed().as_millis() as u32 / 5;
        assert!((2..=most).contains(&worker.host.beats));
        let mut front = chore::Chores::new(Asks(0), &mut worker.host);
        assert_eq!(worker.drive(&mut front), Ok(()));
        told.join().expect("stop");
    });
}

#[test]
fn again() {
    real(|site| {
        let mut worker = work(site, Passes(0), ());
        let mut front = chore::Chores::new(Again(3), &mut ());
        worker.drive(&mut front).expect("again");
        assert_eq!(worker.kinds.0, 4);
    });
}

#[test]
fn width() {
    real(|site| {
        use dope_manifold::worker::Wide;
        const { assert!(<(chore::Chores<Beat>, Lane) as Wide>::WIDTH == 1) }
        let mut host = Desk::default();
        let end = over();
        let bell = site.bell;
        let mut lane = |count: usize| Lane::new(site.ring, &[&end; 3][..count], bell.wake(2));
        let kinds = (
            (chore::Chores::new(Beat, &mut host), lane(1)),
            (chore::Chores::new(Beat, &mut host), (lane(2), lane(3))),
        );
        let mut front = chore::Chores::new(Asks(6), &mut host);
        let mut worker = work(site, kinds, host);
        worker.drive(&mut front).expect("width");
        worker.host.answers.sort_unstable();
        let answers = [(0, 0), (1, 0), (1, 1), (2, 0), (2, 1), (2, 2)];
        assert_eq!(worker.host.answers, answers);
    });
}
