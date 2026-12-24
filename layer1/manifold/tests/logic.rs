use dope::{queue, timer};
use dope_manifold::{conn, io, worker};
use dope_test::{Stock as _, play};

struct Echo;

impl<'d> io::Protocol<'d> for Echo {
    type Host = ();
    type Hold = ();
    type Work = ();
    type Load = &'d [u8];
    type Error = queue::Full;
    const RX: usize = 4096;
    const TX: usize = 4096;
    const DUPLEX: bool = false;
    const FIRST: bool = false;

    fn open(_: &mut (), _: &mut (), _: io::Origin) -> Self {
        Self
    }

    fn turn<'w, O: io::Out<'w, Self::Load>>(
        &mut self,
        io::Turn { io: wire, .. }: io::Turn<'_, 'w, 'd, Self, O>,
    ) -> Result<io::Pause, queue::Full> {
        use dope_manifold::io::Step;
        let (input, mut out) = (&mut wire.input, wire.out.space());
        while let Some(end) = input.bytes().iter().position(|byte| *byte == b'\n') {
            if input.bytes()[0] == b'!' {
                return Err(queue::Full);
            }
            if out.put(&input.bytes()[..=end]).is_err() {
                return Ok(wire.out.tide().full().into());
            }
            input.take(end + 1);
        }
        let step = if input.is_empty() {
            Step::Rest
        } else {
            Step::Read
        };
        Ok(step.into())
    }
}

struct Kind;

impl io::Pace for Kind {
    const IDLE: timer::Span = timer::Span::ms(60_000);
    const SEND: timer::Span = timer::Span::ms(20_000);
}

impl<'d> conn::Kind<'d> for Kind {
    type Protocol = Echo;
    type Intake = conn::Pick<1024, 256>;
    type Pace = Self;
    type Door = conn::Listen<'d, (), 1>;
    const BESIDE: bool = false;
}

struct Rows(conn::Rooms);

impl dope_test::Stock for Rows {
    type Bed<'d> = conn::Bed<'d, Kind, worker::Zero>;
}

type Lab<'r, 'd> = play::Lab<'r, 'd, conn::Conns<'d, Kind, worker::Zero>>;

/// what is asked until nothing is left to do, a line for each enter
fn rest(lab: &mut Lab<'_, '_>) -> Vec<String> {
    lab.enter();
    lab.net.trace();
    loop {
        use dope_manifold::chore::Idle;
        use std::ops::ControlFlow;
        let mut idle = Idle::NEW;
        let ControlFlow::Continue(due) = lab.work.step(lab.now, &mut idle).expect("step");
        lab.work.ring.enter(lab.now, due);
        if !due.is_past(lab.now) && lab.work.ring.is_empty() {
            return lab.net.trace();
        }
    }
}

fn come(lab: &Lab<'_, '_>, slot: u32) {
    use std::net::SocketAddr;
    let from = SocketAddr::from(([192, 0, 2, 1], 7));
    lab.net.at(slot).come(Some(from));
}

fn fill(lab: &mut Lab<'_, '_>, count: u32) {
    rest(lab);
    for slot in 2..2 + count {
        come(lab, slot);
        if slot % 64 == 1 {
            rest(lab);
        }
    }
    rest(lab);
}

fn say(lab: &Lab<'_, '_>, slot: u32, bytes: &[u8]) {
    let peer = lab.net.at(slot);
    peer.got();
    peer.say(bytes);
}

fn run(test: impl for<'r, 'd> FnOnce(&mut Lab<'r, 'd>)) {
    use dope_sys::ring::{Depth, Plan};
    use dope_test::play::{Engine, Net};
    use std::num::NonZeroU32;
    let plan = Plan {
        entries: Depth::fixed::<4096>(),
        returns: Depth::fixed::<8192>(),
        files: NonZeroU32::new(1026).expect("files"),
    };
    let rows = NonZeroU32::new(1024).expect("rows");
    let rooms = conn::Rooms::new::<Kind>(rows).expect("rooms");
    let net = Net::new();
    net.watch();
    Rows(rooms).open::<Engine, _>(&plan, |site| {
        use dope_manifold::worker::Worker;
        let port = site.ring.files(1).expect("port").at(0);
        let door = conn::Listen::new([(port, 256)], (), site.purse);
        let kinds = site.store.0.mount(site.bed, site.ring, door, &mut ());
        let work = Worker {
            ring: site.ring,
            bell: site.bell,
            kinds: kinds.expect("rows"),
            host: (),
        };
        use dope_test::Clock;
        let now = Clock::tick(0);
        test(&mut play::Lab { work, net, now });
    });
}

#[test]
fn one() {
    run(|lab| {
        assert_eq!(rest(lab), ["accept 2..=65, sleep"]);
        come(lab, 2);
        assert_eq!(
            rest(lab),
            ["come 2:8192, accept 66, stand 2:4096, sleep until 60001"]
        );
        for now in [0, 0, 30_000, 30_000] {
            lab.time(now);
            say(lab, 2, b"line\n");
            assert_eq!(rest(lab), ["now 2:5, back 1, sleep until 60001"]);
        }
        lab.net.at(2).space(Some(2));
        say(lab, 2, b"short\n");
        let short = [
            "now 2:6, back 1, sleep until 60001",
            "send 2:4, gone 2:32768, sleep until 50000",
        ];
        assert_eq!(rest(lab), short);
        assert_eq!(
            (lab.net.at(2).got(), lab.net.at(2).sent(9)),
            (b"sh".into(), b"ort\n".into())
        );
        assert_eq!(rest(lab), ["sleep until 50000"]);
        lab.net.at(2).bytes(b"");
        // the kernel holds more of it than its seat has paid for, since it took so slowly
        let end = [
            "shut 2, sleep until 50000",
            "untaken 2, sleep until 50000",
            "close 2, sleep until 50000",
        ];
        assert_eq!(rest(lab), end);
    });
}

#[test]
fn sum() {
    run(|lab| {
        fill(lab, 1);
        let mut line = vec![b'x'; 4096];
        for (size, next) in [
            // so long a line brings a wide window, once
            (4000, "come 2:65536, open 2:131072, "),
            (96, "stand 2:4096 first, "),
            (4096, "stand 2:4096, "),
            (1, ""),
        ] {
            line[size - 1] = b'\n';
            say(lab, 2, &line[..size]);
            line[size - 1] = b'x';
            let answer = format!("now 2:{size}, {next}back 1, sleep until 60001");
            assert_eq!(rest(lab), [answer]);
        }
        say(lab, 2, b"half");
        assert_eq!(rest(lab), ["back 1, sleep until 10000"]);
    });
}

/// whoever has used up his window asks for the next behind all answers
#[test]
fn behind() {
    run(|lab| {
        fill(lab, 3);
        let mut line = [b'x'; 4096];
        line[4095] = b'\n';
        for bytes in [&line[..], &line, b"line\n"].into_iter().zip(2..) {
            say(lab, bytes.1, bytes.0);
        }
        let wide = "come 2:65536, open 2:131072, come 3:65536, open 3:131072";
        let next = "stand 2..=3:4096, back 3, sleep until 60001";
        let answer = format!("now 2..=3:4096, now 4:5, {wide}, {next}");
        assert_eq!(rest(lab), [answer]);
    });
}

#[test]
fn many() {
    run(|lab| {
        fill(lab, 200);
        for _ in 0..4 {
            for slot in 2..202 {
                say(lab, slot, b"line\n");
            }
            let all = "now 2..=201:5, back 200, sleep until 60001";
            assert_eq!(rest(lab), [all]);
        }
    });
}

#[test]
fn dry() {
    run(|lab| {
        fill(lab, 600);
        for slot in 2..602 {
            say(lab, slot, b"line\n");
        }
        let lines = [
            "now 2..=257:5, stand 258..=513:4096, back 256, go",
            "now 258..=513:5, stand 514..=601:4096, back 256, sleep until 60001",
            "now 514..=601:5, back 88, sleep until 60001",
        ];
        assert_eq!(rest(lab), lines);
    });
}

#[test]
fn few() {
    run(|lab| {
        fill(lab, 512);
        for _ in 0..4 {
            for slot in [10, 77, 300] {
                say(lab, slot, b"line\n");
            }
            let line = "now 10:5, now 77:5, now 300:5, back 3, sleep until 60001";
            assert_eq!(rest(lab), [line]);
        }
    });
}

#[test]
fn full() {
    run(|lab| {
        fill(lab, 100);
        let mut line = [b'x'; 3300];
        line[3299] = b'\n';
        for slot in 2..102 {
            say(lab, slot, &line);
        }
        let lines = [
            "now 2..=41:3300, take",
            "now 42..=81:3300, take",
            "now 82..=101:3300, back 100, sleep until 60001",
        ];
        assert_eq!(rest(lab), lines);
    });
}

#[test]
fn ends() {
    run(|lab| {
        fill(lab, 6);
        say(lab, 2, b"!\n");
        let error = [
            "reset 2, end 2, back 1, sleep until 60001",
            "close 2, sleep until 60001",
        ];
        assert_eq!(rest(lab), error);
        lab.net.at(3).space(Some(1));
        say(lab, 3, b"slow\n");
        rest(lab);
        lab.time(21_000);
        assert_eq!(
            rest(lab),
            [
                "reset 3, end 3, sleep until 60001",
                "close 3, sleep until 60001"
            ]
        );
        lab.time(61_000);
        assert_eq!(rest(lab), ["end 4..=7, sleep", "close 4..=7, sleep"]);
        come(lab, 8);
        rest(lab);
        lab.work.tell();
        assert_eq!(rest(lab)[0], "end 8, end 1, sleep until 121001");
        assert_eq!(
            lab.net.ways(),
            [
                "accept flags 1 priority 0 options 0",
                "close flags 40 priority 0 options 0",
                "come flags 41 priority 0 options 0",
                "end flags 1 priority 0 options 0",
                "gone flags 41 priority 0 options 0",
                "now flags 41 priority 0 options 41c0",
                "reset flags 41 priority 0 options 0",
                "send flags 1 priority 0 options 4080",
                "stand flags 21 priority 2 options 0",
            ]
        );
    });
}

#[test]
fn fails() {
    run(|lab| {
        use dope_test::play::What;
        use libc::EINVAL;
        fill(lab, 1);
        lab.net.at(2).fail(What::Pick, EINVAL);
        assert_eq!(rest(lab), ["close 2, sleep until 60001"]);
    });
}
