use crate::common;
use dope::{queue, timer, wake};
use dope_manifold::{desk, io, keep, worker};
use dope_test::play;

struct Far;

impl desk::Pool for Far {
    type Query = ();
    type Reply = ();
    type Fault = desk::Miss;
    type Pin = ();
    type Own = ();
    const DEPTH: usize = 1;
    const ENDLESS: bool = false;
    const MOST: u32 = 64;
    const UP: usize = 64;
    const RETRY: desk::Retry = desk::Retry::new(timer::Span::ms(100), timer::Span::ms(1000));
    const WARM: bool = false;
}

type Slot<'d> = keep::Slot<desk::Wait<'d, Far>, keep::Plain<()>>;
type Many<'d> = keep::Streams<'d, Ask, keep::Plain<()>, 2>;

struct Host<'d> {
    desk: dope_manifold::desk::Desk<'d, Far>,
    slots: keep::Stock<Slot<'d>>,
}

impl worker::Host for Host<'_> {
    type Log = ();
}

impl<'d> desk::Lend<'d, Far> for Host<'d> {
    fn desk(&mut self) -> &mut dope_manifold::desk::Desk<'d, Far> {
        &mut self.desk
    }
}

impl<'d> keep::Lent<Slot<'d>> for Host<'d> {
    fn stock(&mut self) -> &mut keep::Stock<Slot<'d>> {
        &mut self.slots
    }
}

/// asks once and waits
struct Ask;

impl io::Pace for Ask {}

impl<'d> io::Protocol<'d> for Ask {
    type Host = Host<'d>;
    type Hold = ();
    type Work = desk::Wait<'d, Far>;
    type Load = &'d [u8];
    type Error = queue::Full;
    const RX: usize = 1;
    const TX: usize = 1;
    const DUPLEX: bool = true;
    const FIRST: bool = false;

    fn open(_: &mut Host<'d>, (): &mut (), _: io::Origin) -> Self {
        Self
    }

    fn turn<'w, O: io::Out<'w, Self::Load>>(
        &mut self,
        io::Turn {
            host,
            io: wire,
            work,
            ..
        }: io::Turn<'_, 'w, 'd, Self, O>,
    ) -> Result<io::Pause, queue::Full> {
        if let desk::Look::Idle(idle) = work.keep().look(&host.desk) {
            idle.ask(&mut host.desk, wire.seen.wake(), ());
        }
        Ok(io::Step::Wait.into())
    }
}

/// others grow the desk's memory; whoever is settled next is charged for it
fn owe<'d>(host: &mut Host<'d>, wake: wake::Wake<'d>) {
    for _ in 0..4 {
        let mut wait: desk::Wait<'d, Far> = common::make(host);
        let desk::Look::Idle(idle) = wait.look(&host.desk) else {
            panic!("nothing is asked yet")
        };
        let mut note = idle.note(&mut host.desk);
        assert!(note.space().put(&[0; 64]).is_ok());
        note.ask(wake, ());
    }
}

fn settle<'d, W: keep::Keep<'d, Host<'d>>>(work: &mut W, host: &mut Host<'d>) -> u64 {
    let mut growth = 0;
    work.settle(host, &mut growth);
    growth
}

fn ring<'d, W: keep::Keep<'d, Host<'d>>>(work: &mut W, bell: u32, host: &mut Host<'d>) {
    work.rung(Some(bell), host, &mut 0);
}

/// two streams that asked and were settled
fn run(test: impl for<'d> FnOnce(&mut Many<'d>, &mut Host<'d>, &mut play::Wire<'d>)) {
    use dope_sys::ring::{Depth, Plan};
    use dope_test::{
        Stock as _,
        play::{Engine, Net},
    };
    use std::num::NonZeroU32;
    let plan = Plan {
        entries: Depth::fixed::<4>(),
        returns: Depth::fixed::<8>(),
        files: NonZeroU32::MIN,
    };
    let _net = Net::new();
    ().open::<Engine, _>(&plan, |site| {
        use dope::random::{Domain, Salt, Seed};
        let salt = Salt::from_seed(&Seed::from_bytes([5; 16]), Domain::new(*b"settling", 0));
        let (desk, _dial) = dope_manifold::desk::Desk::open(site.seed, 1, salt, ());
        let slots = keep::Stock::new(1);
        let mut host = Host { desk, slots };
        let mut wire = play::Wire::new(site.bell.wake(0), 1);
        let mut work: Many = common::make(&mut host);
        for _ in 0..2 {
            let live = work.open(keep::Plain(()), &mut host).expect("stream").live;
            let said = live.turn::<Ask, _>(&mut Ask, &mut (), &mut host, &mut wire.lend());
            assert_eq!(said.expect("asked").pause.step, io::Step::Wait);
        }
        owe(&mut host, wire.wake);
        assert_ne!(settle(&mut work, &mut host), 0, "both had a turn");
        owe(&mut host, wire.wake);
        assert_eq!(settle(&mut work, &mut host), 0, "nothing was done since");
        test(&mut work, &mut host, &mut wire);
        assert_ne!(settle(&mut work, &mut host), 0);
        owe(&mut host, wire.wake);
        assert_eq!(settle(&mut work, &mut host), 0, "once");
    });
}

#[test]
fn turned() {
    run(|work, host, wire| {
        let live = work.at(1).expect("stream").live;
        let said = live.turn::<Ask, _>(&mut Ask, &mut (), host, &mut wire.lend());
        assert_eq!(said.expect("waits").pause.step, io::Step::Wait);
    });
}

#[test]
fn rung() {
    run(|work, host, _| ring(work, 1, host));
}

#[test]
fn lent() {
    run(|work, _, _| {
        work.at(1).expect("stream").live.work();
    });
}

#[test]
fn stays() {
    run(|work, host, wire| {
        work.close(1, host);
        let now = wire.now;
        let vacant = work.vacant(host).expect("place");
        let told = vacant.turn((&mut Ask, &mut ()), host, &mut wire.lend());
        let (told, turned) = told.expect("asked");
        turned.goes::<Ask>(keep::Plain(()), (&told, now));
    });
}
