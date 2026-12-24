//! one dialled connection whose turns the test writes
use crate::{conn, desk, io, rows, search, worker};
use dope::{queue, timer, wake};
use dope_test::play;
use o3::proof::region;

const SLOT: u32 = 1;
/// the bell of the asker, behind the only row
const ASKER: u32 = 5;

/// what one turn does; its last act is its answer
#[derive(Clone, Copy, Debug)]
pub(super) enum Act {
    Put(usize),
    /// sent without a copy
    Carry(usize),
    Take(usize),
    /// passes one byte on, which stays unread
    Show,
    Read,
    Spend,
    Wait,
}

#[derive(Clone, Copy, Debug)]
pub(super) enum Step {
    /// received bytes, and what the turn does with them
    Bytes(usize, &'static [Act]),
    Sent(usize),
    /// one millisecond passes
    Later,
}

pub(super) struct World<'d> {
    users: desk::Desk<'d, rows::Users>,
    tag: Option<desk::Tag<'d, rows::Users>>,
    bell: &'d wake::Bell,
    acts: &'static [Act],
    lines: Vec<String>,
}

impl worker::Host for World<'_> {
    type Log = ();
}

impl<'d> desk::Lend<'d, rows::Users> for World<'d> {
    fn desk(&mut self) -> &mut desk::Desk<'d, rows::Users> {
        &mut self.users
    }
}

struct Lane;

impl<'d> io::Protocol<'d> for Lane {
    type Host = World<'d>;
    type Hold = desk::Lane<'d, rows::Users>;
    /// the question that it answers itself
    type Work = desk::Wait<'d, rows::Users>;
    type Load = &'d [u8];
    type Error = ();
    const RX: usize = 4;
    const TX: usize = 4;
    const DUPLEX: bool = true;
    const FIRST: bool = true;

    fn open(_: &mut World<'d>, _: &mut Self::Hold, _: io::Origin) -> Self {
        Self
    }

    fn turn<'w, O: io::Out<'w, Self::Load>>(
        &mut self,
        turn: crate::io::Turn<'_, 'w, 'd, Self, O>,
    ) -> Result<io::Pause, ()> {
        use std::mem::take;
        let crate::io::Turn {
            hold,
            mut work,
            host,
            io,
        } = turn;
        let World { users, tag, .. } = host;
        let wake = io.seen.wake();
        if tag.is_none() {
            use crate::desk::{Look, Next};
            if let Look::Idle(idle) = work.lend().keep().look(users) {
                idle.ask(users, host.bell.wake(ASKER), 1);
            }
            // called again once the question is in the line
            let Some(Next::Query(pull)) = hold.pull(users, wake) else {
                return Ok(crate::io::Step::Read.into());
            };
            *tag = Some(pull.mark(usize::MAX).0);
        }
        let acts = take(&mut host.acts);
        host.lines.push(format!("turn {acts:?}"));
        for &act in acts {
            match act {
                Act::Put(count) => {
                    let put = io.out.space().put(&b"page"[..count]);
                    assert!(put.is_ok());
                }
                Act::Carry(count) => {
                    use crate::io::Text;
                    let mut load = (&b"loaded"[..count]).into();
                    assert!(io.out.send(Text::Load(&mut load)).is_ok());
                }
                Act::Take(count) => assert!(io.input.take(count).is_some()),
                Act::Show => {
                    let mut order = tag.as_ref().expect("an order").open(users);
                    assert!(order.part(&mut io.input, 1).is_ok());
                }
                Act::Read => return Ok(crate::io::Step::Read.into()),
                Act::Wait => return Ok(crate::io::Step::Wait.into()),
                Act::Spend => {
                    while io.units.spend().is_ok() {}
                    return Ok(crate::io::Step::Spent.into());
                }
            }
        }
        Ok(crate::io::Step::Read.into())
    }
}

impl<'d> desk::Carry<'d, rows::Users> for Lane {
    fn blame(_: io::Cause<&()>) -> desk::Miss {
        desk::Miss::Lost
    }
}

impl<'d> conn::Kind<'d> for Lane {
    type Protocol = Self;
    type Intake = conn::Own<1>;
    type Pace = rows::Slow<false>;
    type Door = desk::Dial<'d, rows::Users>;
    const BESIDE: bool = true;
}

type Work<'r, 'd> = worker::Worker<'r, 'd, conn::Conns<'d, Lane, worker::Zero>, play::Engine>;

/// a connection whose first turn does `first`, and then these steps
pub(super) struct Run<'a> {
    net: play::Net,
    now: timer::Tick,
    first: &'static [Act],
    steps: &'a [Step],
}

impl Run<'_> {
    fn pass(&mut self, work: &mut Work<'_, '_>) {
        use dope::timer::Due;
        if self.net.is_told() {
            work.ring.enter(self.now, Due::PAST);
            self.net.trace();
        }
        for _ in 0..9 {
            use crate::{chore, tale, view::stands};
            use dope_test::Ear;
            use std::ops::ControlFlow;
            let mut idle = chore::Idle::NEW;
            let ControlFlow::Continue(due) = work.step(self.now, &mut idle).expect("step");
            work.ring.enter(self.now, Due::PAST);
            let is_rung = Ear(work.bell).is_rung(ASKER);
            if is_rung {
                Ear(work.bell).hush(ASKER);
            }
            let lines = &mut work.host.lines;
            lines.extend(self.net.trace().into_iter().filter(|line| line != "go"));
            lines.extend(is_rung.then(|| "the asker is rung".into()));
            lines.push(format!("sleeps {}", tale::due(due, self.now)));
            lines.extend(stands(&work.kinds, self.now));
            if !self.net.is_told() && !due.is_past(self.now) {
                return;
            }
        }
        panic!("worker never rests");
    }
}

impl queue::Start<play::Engine> for Run<'_> {
    type Store = search::Store;
    type Bed<'d>
        = search::Bed<'d, worker::Zero>
    where
        Self: 'd;
    type Out = Vec<String>;

    fn start<'d>(
        mut self,
        ring: &mut queue::Ring<'d, play::Engine>,
        seed: region::Sprout<'d, ()>,
        ([side, ..], bell, _): &'d mut search::Store,
        bed: &'d mut Self::Bed<'d>,
    ) -> Self::Out
    where
        Self: 'd,
    {
        use crate::search::{build, salt};
        use dope_test::play::What;
        use std::net::SocketAddr;
        let (mut users, dial) = desk::Desk::open(seed, 1, salt(), ());
        let server = SocketAddr::from(([127, 0, 0, 1], 1));
        let group = users.group(0).expect("group");
        group.hold(&mut users, 1);
        group.aim(&mut users, &[(&server).into()], None);
        let bell = &*bell;
        let mut host = World {
            users,
            tag: None,
            bell,
            acts: self.first,
            lines: Vec::new(),
        };
        let kinds = build(1, side, bed, ring, dial, &mut host);
        let mut work = worker::Worker {
            ring,
            bell,
            kinds,
            host,
        };
        self.net.watch();
        self.pass(&mut work);
        work.host.lines.clear();
        self.net.at(SLOT).done(What::Connect);
        self.pass(&mut work);
        assert!(work.host.acts.is_empty(), "a first turn");
        for &step in self.steps {
            work.host.lines.push(format!("{step:?}"));
            match step {
                Step::Bytes(count, acts) => {
                    work.host.acts = acts;
                    self.net.at(SLOT).bytes(&b"reply"[..count]);
                }
                Step::Sent(count) => {
                    self.net.at(SLOT).sent(count);
                }
                Step::Later => {
                    use dope::timer::Span;
                    self.now = dope_test::Clock::end(self.now, Span::ms(1));
                }
            }
            self.pass(&mut work);
        }
        work.host.lines
    }
}

/// what the connection does, line by line
pub(super) fn tell(first: &'static [Act], steps: &[Step]) -> Vec<String> {
    use crate::search::plain;
    use dope_sys::ring::{Depth, Plan};
    use std::num::NonZeroU32;
    let plan = Plan {
        entries: Depth::fixed::<16>(),
        returns: Depth::fixed::<32>(),
        files: NonZeroU32::new(4).expect("slots"),
    };
    let net = play::Net::new();
    let run = Run {
        net,
        now: dope_test::Clock::tick(0),
        first,
        steps,
    };
    let mut store = plain();
    queue::Ring::<play::Engine>::mount(&plan, &mut store, run).expect("mount")
}
