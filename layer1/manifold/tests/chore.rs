use dope::{queue, timer, wake};
use dope_manifold::{chore, keep, worker};
use dope_sys::ring;
use dope_test::{Stock as _, play};
use std::{cell, convert, io, ops, rc};

fn run(test: impl for<'r, 'd> FnOnce(dope_test::Site<'r, 'd, (), play::Engine>, play::Net)) {
    use dope_sys::ring::{Depth, Plan};
    use std::num::NonZeroU32;
    let plan = Plan {
        entries: Depth::fixed::<4>(),
        returns: Depth::fixed::<8>(),
        files: NonZeroU32::new(4).expect("files"),
    };
    let net = play::Net::new();
    ().open::<play::Engine, _>(&plan, |site| test(site, net));
}

struct Host<T>(T);

impl<T> worker::Host for Host<T> {
    type Log = ();
}

struct Kind;

impl worker::Wide for Kind {
    type Own = Self;
    const WIDTH: u8 = 1;
    const BELLS: wake::Size = wake::Size::of(2, 0);
    const NEED: u32 = 2;
    const MORE: u32 = 3;
}

impl<'d, N: worker::Nat> worker::Kinds<'d, N> for Kind {
    type Host = Host<Vec<(u8, wake::At)>>;

    fn wake<K: ring::raw::Kernel>(
        &mut self,
        _: timer::Tick,
        host: &mut Self::Host,
        _: &mut queue::Ring<'d, K>,
        bell: &'d wake::Bell,
    ) {
        let own = N::BELL.rows(0);
        while let Ok(row) = bell.within(own, 0..2) {
            host.0.push((N::N, own.at(row)));
        }
    }
}

struct Mark(u8);

impl chore::Chore<'_> for Mark {
    type Host = Host<Vec<(u8, wake::At)>>;
    type Work = ();
    type Out = convert::Infallible;

    fn turn(
        &mut self,
        _: &mut (),
        host: &mut Self::Host,
        _: timer::Tick,
        wake: wake::Wake<'_>,
    ) -> ops::ControlFlow<Self::Out, timer::Due> {
        host.0.push((self.0, wake.at));
        ops::ControlFlow::Continue(timer::Due::NONE)
    }
}

/// two kinds and two chores in any nesting have the same numbers and bells
fn order<'d, T: worker::Kinds<'d, worker::Zero, Host = Host<Vec<(u8, wake::At)>>>>(
    ring: &mut queue::Ring<'d, play::Engine>,
    bell: &'d wake::Bell,
    kinds: T,
) {
    let bells = wake::Size::of(6, 0);
    assert_eq!((T::WIDTH, T::BELLS, T::NEED, T::MORE), (2, bells, 4, 6));
    let mut worker = dope_manifold::worker::Worker {
        ring,
        bell,
        kinds,
        host: Host(Vec::new()),
    };
    let mut idle = chore::Idle::NEW;
    let rest = Ok(ops::ControlFlow::Continue(timer::Due::NONE));
    assert_eq!(worker.step(dope_test::Clock::tick(0), &mut idle), rest);
    assert_eq!(worker.host.0, [(2, 2.into()), (3, 5.into())]);
    for (kind, at) in [0, 0, 2, 1, 1, 3].into_iter().zip(0..) {
        worker.host.0.clear();
        bell.wake(at).wake();
        assert_eq!(worker.step(dope_test::Clock::tick(0), &mut idle), rest);
        assert_eq!(worker.host.0, [(kind, at.into())]);
        quiet(&mut worker, &mut idle, 0, timer::Span::NEVER);
        assert_eq!(worker.host.0, [(kind, at.into())]);
    }
}

/// a hundred passes that change nothing
fn quiet<
    'd,
    T: worker::Kinds<'d, worker::Zero, Host: worker::Host>,
    F: chore::Front<'d, Host = T::Host>,
>(
    worker: &mut dope_manifold::worker::Worker<'_, 'd, T, play::Engine>,
    front: &mut F,
    ms: u64,
    rest: timer::Span,
) {
    for _ in 0..100 {
        let now = dope_test::Clock::tick(ms);
        let end = worker.step(now, front);
        assert!(matches!(end, Ok(ops::ControlFlow::Continue(due)) if due.rest(now) == rest));
    }
}

struct Alarm(usize);

impl chore::Chore<'_> for Alarm {
    type Host = Host<[u32; 3]>;
    type Work = ();
    type Out = convert::Infallible;

    fn turn(
        &mut self,
        _: &mut (),
        host: &mut Self::Host,
        now: timer::Tick,
        _: wake::Wake<'_>,
    ) -> ops::ControlFlow<Self::Out, timer::Due> {
        host.0[self.0] += 1;
        ops::ControlFlow::Continue(now.after(timer::Span::ms(self.0 as u64 * 10 + 9)))
    }
}

/// counts its turns in the state of the host
struct Client;

impl chore::Chore<'_> for Client {
    type Host = Host<rc::Rc<cell::Cell<u8>>>;
    type Work = keep::Plain<Option<rc::Rc<cell::Cell<u8>>>>;
    type Out = u8;

    fn turn(
        &mut self,
        work: &mut Self::Work,
        host: &mut Self::Host,
        now: timer::Tick,
        _: wake::Wake<'_>,
    ) -> ops::ControlFlow<u8, timer::Due> {
        let turn = host.0.get() + 1;
        host.0.set(turn);
        match turn {
            1 => {
                work.0 = Some(host.0.clone());
                ops::ControlFlow::Continue(now.after(timer::Span::ms(9)))
            }
            2 => ops::ControlFlow::Continue(timer::Due::NONE),
            _ => ops::ControlFlow::Break(turn),
        }
    }
}

struct Back;

impl chore::Chore<'_> for Back {
    type Host = Host<rc::Rc<cell::Cell<u8>>>;
    type Work = ();
    type Out = convert::Infallible;

    fn turn(
        &mut self,
        _: &mut (),
        _: &mut Self::Host,
        _: timer::Tick,
        _: wake::Wake<'_>,
    ) -> ops::ControlFlow<Self::Out, timer::Due> {
        ops::ControlFlow::Continue(timer::Due::NONE)
    }
}

#[test]
fn numbers() {
    run(|site, _| {
        let (ring, bell) = (site.ring, site.bell);
        let mark = |n| chore::Chores::new(Mark(n), &mut Host(Vec::new()));
        order(ring, bell, (((Kind, mark(2)), Kind), mark(3)));
        order(ring, bell, ((Kind, (mark(2), Kind)), mark(3)));
        order(ring, bell, ((Kind, mark(2)), (Kind, mark(3))));
        order(ring, bell, (Kind, ((mark(2), Kind), mark(3))));
        order(ring, bell, (Kind, (mark(2), (Kind, mark(3)))));
    });
}

#[test]
fn client() {
    run(|site, net| {
        use dope_manifold::worker::Stopped;
        use dope_test::play::What;
        let mut host = Host(rc::Rc::default());
        let kinds = chore::Chores::new(Back, &mut host);
        let mut front = chore::Chores::new(Client, &mut host);
        let mut worker = dope_manifold::worker::Worker {
            ring: site.ring,
            bell: site.bell,
            kinds,
            host,
        };
        quiet(&mut worker, &mut front, 0, timer::Span::ms(10));
        assert_eq!(worker.host.0.get(), 1);
        quiet(&mut worker, &mut front, 10, timer::Span::NEVER);
        assert_eq!(worker.host.0.get(), 2);
        assert_eq!(rc::Rc::strong_count(&worker.host.0), 2);
        let (end, _open) = io::pipe().expect("pipe");
        worker.watch(end).expect("watch");
        worker
            .ring
            .enter(dope_test::Clock::tick(10), timer::Due::PAST);
        net.at(1).done(What::Poll);
        assert_eq!(worker.drive(&mut front), Ok(3));
        assert_eq!(rc::Rc::strong_count(&worker.host.0), 1);
        worker
            .ring
            .enter(dope_test::Clock::tick(10), timer::Due::PAST);
        assert_eq!(
            worker.step(dope_test::Clock::tick(10), &mut front),
            Err(Stopped)
        );
        assert_eq!(worker.host.0.get(), 3);
    });
}

#[test]
fn team() {
    run(|site, _| {
        let mut host = Host([0; 3]);
        let kinds = (
            chore::Team::<Alarm, 0>::new([], &mut host),
            chore::Team::<Alarm, 4>::new([Alarm(0), Alarm(1), Alarm(2)], &mut host),
        );
        let mut worker = dope_manifold::worker::Worker {
            ring: site.ring,
            bell: site.bell,
            kinds,
            host,
        };
        let mut idle = chore::Idle::NEW;
        quiet(&mut worker, &mut idle, 0, timer::Span::ms(10));
        assert_eq!(worker.host.0, [1, 1, 1]);
        quiet(&mut worker, &mut idle, 10, timer::Span::ms(10));
        assert_eq!(worker.host.0, [2, 1, 1]);
        site.bell.wake(2).wake();
        quiet(&mut worker, &mut idle, 11, timer::Span::ms(9));
        assert_eq!(worker.host.0, [2, 1, 2]);
    });
}

#[test]
fn empty() {
    run(|site, _| {
        let mut host = Host([0; 3]);
        let mut worker = dope_manifold::worker::Worker {
            ring: site.ring,
            bell: site.bell,
            kinds: chore::Team::<Alarm, 3>::new([], &mut host),
            host,
        };
        let mut idle = chore::Idle::NEW;
        quiet(&mut worker, &mut idle, 0, timer::Span::NEVER);
    });
}

#[test]
fn nothing() {
    run(|site, _| {
        use std::os::fd::AsFd;
        let (end, _open) = io::pipe().expect("pipe");
        let slot = site.ring.files(1).expect("files").at(0);
        site.ring.install(slot, end.as_fd()).expect("install");
        let mut worker = dope_manifold::worker::Worker {
            ring: site.ring,
            bell: site.bell,
            kinds: Kind,
            host: Host(Vec::new()),
        };
        let mut idle = chore::Idle::NEW;
        for rest in [timer::Span::NEVER, timer::Span::ZERO] {
            use dope::queue::{One, Poll, Tag};
            let slots = worker.ring.room::<One>().expect("entry");
            let _ = slots.ask::<Poll, Tag<0>>(slot, 0);
            quiet(&mut worker, &mut idle, 0, rest);
        }
        assert!(worker.host.0.is_empty());
    });
}
