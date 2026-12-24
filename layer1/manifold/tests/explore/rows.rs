use crate::{
    conn::{self, life},
    desk, io, keep, worker,
};
use dope::{timer, wake};
use dope_test::play;
use std::{collections, hash};

pub(super) enum Users {}

impl desk::Pool for Users {
    type Query = u8;
    type Reply = ();
    type Fault = desk::Miss;
    type Pin = ();
    type Own = ();
    const DEPTH: usize = 2;
    const ENDLESS: bool = false;
    const MOST: u32 = 1;
    const UP: usize = 0;
    const RETRY: desk::Retry = desk::Retry::new(timer::Span::ms(1), timer::Span::ms(1000));
    const WARM: bool = false;
}

pub(super) struct World<'d> {
    pub users: desk::Desk<'d, Users>,
    pub purse: &'d conn::Purse,
    /// bytes that bodies have earned in this pass
    pub earned: u32,
    pub logs: Vec<Log<'d>>,
    pub opened: u8,
    pub turns: u32,
    pub pass: u32,
}

impl worker::Host for World<'_> {
    type Log = ();
}

#[derive(Default)]
pub(super) struct Log<'d> {
    pub wake: Option<wake::Wake<'d>>,
    pub push: bool,
    pub out: Vec<u8>,
    pub turns: u32,
    pub last: u32,
    pub spent: u32,
    pub owns: bool,
}

impl<'d> desk::Lend<'d, Users> for World<'d> {
    fn desk(&mut self) -> &mut desk::Desk<'d, Users> {
        &mut self.users
    }
}

pub(super) struct Carrier<'d> {
    tags: collections::VecDeque<desk::Tag<'d, Users>>,
}

impl hash::Hash for Carrier<'_> {
    fn hash<H: hash::Hasher>(&self, h: &mut H) {
        self.tags.len().hash(h);
    }
}

impl<'d> io::Protocol<'d> for Carrier<'d> {
    type Host = World<'d>;
    type Hold = desk::Lane<'d, Users>;
    type Work = ();
    type Load = &'d [u8];
    type Error = ();
    const RX: usize = 4;
    const TX: usize = 4;
    const DUPLEX: bool = true;
    const FIRST: bool = true;

    fn open(_: &mut World<'d>, _: &mut Self::Hold, _: io::Origin) -> Self {
        Self {
            tags: collections::VecDeque::new(),
        }
    }

    fn turn<'w, O: io::Out<'w, Self::Load>>(
        &mut self,
        turn: crate::io::Turn<'_, 'w, 'd, Self, O>,
    ) -> Result<io::Pause, ()> {
        use crate::desk::Next;
        let (io, desk, lane) = (turn.io, &mut turn.host.users, turn.hold);
        while !io.input.is_empty() {
            let tag = self.tags.pop_front().expect("order");
            let mut order = tag.open(desk);
            assert!(order.part(&mut io.input, 1).is_ok());
            tag.done(desk, ());
        }
        while let Some(Next::Query(pull)) = lane.pull(desk, io.seen.wake()) {
            if io.out.space().put(&[*pull.ask().query]).is_err() {
                return Ok(io.out.tide().full().into());
            }
            let (tag, _) = pull.mark(usize::MAX);
            self.tags.push_back(tag);
        }
        Ok(crate::io::Step::Rest.into())
    }
}

impl<'d> desk::Carry<'d, Users> for Carrier<'d> {
    fn blame(_: io::Cause<&()>) -> desk::Miss {
        desk::Miss::Lost
    }
}

/// eight `WINDOWS`: rows that continue get one turn and one window a pass
pub(super) struct Slow<const SHUT: bool, const WINDOWS: usize = 0>;

impl<const SHUT: bool, const WINDOWS: usize> io::Pace for Slow<SHUT, WINDOWS> {
    const SHARE: u32 = if WINDOWS == 8 { 1 } else { 128 << 10 };
    const IDLE: timer::Span = timer::Span::ms(1_000_000);
    const READ: timer::Span = timer::Span::ms(1_100_000);
    const WAIT: timer::Span = timer::Span::ms(1_200_000);
    const SEND: timer::Span = timer::Span::ms(1_300_000);
    const SHUT: Option<timer::Span> = if SHUT {
        Some(timer::Span::ms(1_400_000))
    } else {
        None
    };
    const UNITS: u32 = 1;
}

impl<'d> conn::Kind<'d> for Carrier<'d> {
    type Protocol = Self;
    type Intake = conn::Own<1>;
    type Pace = Slow<false>;
    type Door = desk::Dial<'d, Users>;
    const BESIDE: bool = true;
}

#[derive(Hash)]
pub(super) struct Probe<const D: bool, const F: bool> {
    pub(super) id: u8,
    greeted: bool,
}

#[derive(Default, Hash)]
pub(super) struct Job {
    order: u8,
    number: u8,
    count: u8,
    pub(super) held: Held,
}

/// what an exchange has on loan
#[derive(Default)]
pub(super) struct Held(Vec<conn::Loan>);

impl Held {
    pub(super) fn sum(&self) -> u32 {
        self.0.iter().map(conn::Loan::size).sum()
    }
}

impl hash::Hash for Held {
    fn hash<H: hash::Hasher>(&self, h: &mut H) {
        for loan in &self.0 {
            loan.size().hash(h);
        }
    }
}

/// what a large text of a page asks for
const GIFT: u32 = 12;

/// writes `bytes`, and records them
fn put<'w, L>(
    out: &mut impl io::Out<'w, L>,
    log: &mut Vec<u8>,
    bytes: &[u8],
) -> Result<(), io::Step> {
    if out.space().put(bytes).is_err() {
        return Err(out.tide().full());
    }
    log.extend(bytes);
    Ok(())
}

impl<'d, const D: bool, const F: bool> Probe<D, F> {
    /// the due of the protocol, far below those of the wire (1,000,000 and more)
    pub(super) fn is_own(due: timer::Due, now: timer::Tick) -> bool {
        due.rest(now) < timer::Span::ms(900_000)
    }

    /// an error is the step of a turn that could not go on, or none for a failure
    fn step<'w, O: io::Out<'w, &'d [u8]>>(
        &mut self,
        turn: &mut crate::io::Turn<'_, 'w, 'd, Self, O>,
    ) -> Result<io::Pause, Option<io::Step>> {
        use crate::desk::Look;
        let crate::io::Turn { work, host, io, .. } = turn;
        let users = &mut host.users;
        let earned = &mut host.earned;
        let at = if host.logs.len() == 1 {
            0
        } else {
            self.id as usize - 1
        };
        host.turns += 1;
        let (last, pass) = (host.turns, host.pass);
        let host = &mut host.logs[at];
        assert!(pass == 0 || host.spent != pass, "a second share in a pass");
        host.wake = Some(io.seen.wake());
        host.turns += 1;
        host.last = last;
        host.owns = false;
        let (keep::Plain(job), (first, both)) = work.lend().keep();
        if !self.greeted {
            put(&mut io.out, &mut host.out, b"H")?;
            self.greeted = true;
        }
        if host.push {
            match put(&mut io.out, &mut host.out, b"P") {
                Ok(()) => host.push = false,
                Err(_) if matches!(job.order, b'a' | b'w' | b'f' | b'j') => {}
                Err(step) => return Err(Some(step)),
            }
        }
        if job.order == 0 {
            let Some(&mut [order, number]) = io.input.take(2) else {
                return Ok(crate::io::Step::Rest.into());
            };
            *job = Job {
                order,
                number,
                ..Job::default()
            };
        }
        let digit = job.number;
        let query = 10 * self.id + (digit - b'0');
        let wake = io.seen.wake();
        match job.order {
            // rings its own bell, answers afterwards
            b'b' if job.count == 0 => {
                job.count = 1;
                wake.wake();
                return Ok(crate::io::Step::Wait.into());
            }
            b'b' | b'd' | b'e' => put(&mut io.out, &mut host.out, &[digit, job.order])?,
            // two pages of output for one letter
            b'l' => {
                while job.count < 4 {
                    put(&mut io.out, &mut host.out, &[digit, b'l'])?;
                    job.count += 1;
                }
            }
            b's' => {
                while job.count < 3 {
                    if io.units.spend().is_err() {
                        host.spent = pass;
                        return Err(Some(crate::io::Step::Spent));
                    }
                    job.count += 1;
                }
                put(&mut io.out, &mut host.out, &[digit, b's'])?;
            }
            b'g' => {
                while job.count < 3 {
                    if io.input.take(1).is_none() {
                        return Ok(crate::io::Step::Read.into());
                    }
                    job.count += 1;
                }
                put(&mut io.out, &mut host.out, &[digit, b'g'])?;
            }
            // a body in three pieces; each letter stands for four, and a buffer that doubles owes twice as much
            b'p' => {
                while job.count < 3 {
                    if io.input.take(1).is_none() {
                        return Ok(crate::io::Step::Read.into());
                    }
                    let loan = io.seen.pass.purse.earn(io.seen.row, 8, io.seen.now);
                    *earned += loan.size();
                    job.held.0.push(loan);
                    job.count += 1;
                }
                put(&mut io.out, &mut host.out, &[digit, b'p'])?;
            }
            // two pages of output, as a gift; without room for it four times `!`
            b'm' | b'n' => {
                if job.order == b'm' && job.held.0.is_empty() {
                    match io.seen.lend(GIFT) {
                        Some(loan) => job.held.0.push(loan),
                        None => job.order = b'n',
                    }
                }
                let byte = if job.order == b'm' { b'm' } else { b'!' };
                while job.count < 4 {
                    put(&mut io.out, &mut host.out, &[digit, byte])?;
                    job.count += 1;
                }
            }
            b'q' => {
                if let Look::Idle(idle) = first.look(users) {
                    idle.ask(users, wake, query);
                }
                put(&mut io.out, &mut host.out, &[digit, b'q'])?;
            }
            b'f' => {
                if job.count == 0 {
                    if let Look::Idle(idle) = first.look(users) {
                        idle.ask(users, wake, query);
                    }
                    job.count = 1;
                    return Ok(crate::io::Step::Wait.into());
                }
                put(&mut io.out, &mut host.out, &[digit, b'f'])?;
            }
            b'a' | b'w' => {
                if job.order == b'w' && job.count == 0 {
                    put(&mut io.out, &mut host.out, b"~")?;
                    job.count = 1;
                }
                match first.look(users) {
                    Look::Idle(idle) => {
                        idle.ask(users, wake, query);
                        return Ok(crate::io::Step::Wait.into());
                    }
                    Look::Busy(_) => return Ok(crate::io::Step::Wait.into()),
                    Look::Done(answer, busy) => {
                        let byte = if answer.is_ok() {
                            busy.bytes()[0]
                        } else {
                            b'!'
                        };
                        put(&mut io.out, &mut host.out, &[digit, byte])?;
                    }
                }
            }
            b'j' => {
                if job.count == 0 {
                    if io.out.space().spare() < 2 {
                        return Err(Some(io.out.tide().full()));
                    }
                    job.count = 1;
                }
                let mut bytes = [b'!'; 2];
                let mut all = true;
                for (at, wait) in both.iter_mut().enumerate() {
                    match wait.look(users) {
                        Look::Idle(idle) => {
                            idle.ask(users, wake, query + at as u8);
                            all = false;
                        }
                        Look::Busy(_) => all = false,
                        Look::Done(answer, busy) if answer.is_ok() => bytes[at] = busy.bytes()[0],
                        Look::Done(_, _) => {}
                    }
                }
                if !all {
                    return Ok(crate::io::Step::Wait.into());
                }
                put(&mut io.out, &mut host.out, &bytes)?;
            }
            b'c' => {
                put(&mut io.out, &mut host.out, &[digit, b'c'])?;
                return Ok(crate::io::Step::Close.into());
            }
            b'x' => return Err(None),
            _ => panic!("bad order {}", job.order),
        }
        host.owns = matches!(job.order, b'b' | b'd');
        *job = Job::default();
        if host.push {
            put(&mut io.out, &mut host.out, b"P")?;
            host.push = false;
        }
        Ok(if host.owns {
            crate::io::Step::Rest.by(io.seen.now.after(timer::Span::ms(500_000)))
        } else {
            crate::io::Step::Rest.into()
        })
    }
}

impl<'d, const D: bool, const F: bool> io::Protocol<'d> for Probe<D, F> {
    type Host = World<'d>;
    type Hold = ();
    type Work = (
        keep::Plain<Job>,
        (desk::Wait<'d, Users>, [desk::Wait<'d, Users>; 2]),
    );
    type Load = &'d [u8];
    type Error = ();
    const RX: usize = 4;
    const TX: usize = 4;
    const DUPLEX: bool = D;
    const FIRST: bool = F;

    fn open(host: &mut World<'d>, (): &mut (), _: io::Origin) -> Self {
        host.opened += 1;
        Self {
            id: host.opened,
            greeted: !F,
        }
    }

    fn turn<'w, O: io::Out<'w, Self::Load>>(
        &mut self,
        mut turn: crate::io::Turn<'_, 'w, 'd, Self, O>,
    ) -> Result<io::Pause, ()> {
        let pause = self.step(&mut turn);
        pause.or_else(|step| step.map(Into::into).ok_or(()))
    }
}

pub(super) struct Side<const D: bool, const B: bool, const F: bool, const S: bool>;

impl<'d, const D: bool, const B: bool, const F: bool, const S: bool> conn::Kind<'d>
    for Side<D, B, F, S>
{
    type Protocol = Probe<D, F>;
    type Intake = conn::Own<1>;
    type Pace = Slow<S>;
    type Door = conn::Listen<'d, Space, 1>;
    const BESIDE: bool = B;
}

/// lets everybody in
pub(super) struct Space;

pub(super) struct Pass;

impl conn::Limit for Space {
    type Permit = Pass;

    fn come(&mut self, _: &io::Origin) -> Option<Pass> {
        Some(Pass)
    }
}

/// the orders of every lane, by asker
pub(super) fn orders<'d, K, N: worker::Nat>(
    lanes: &[life::Row<'d, K, N>],
    desk: &desk::Desk<'d, Users>,
    held: &[Option<u32>],
    h: &mut impl hash::Hasher,
) where
    K: conn::Kind<'d, Protocol = Carrier<'d>>,
{
    for (at, lane) in (0..).zip(lanes) {
        use crate::conn::life::Stage;
        if let Stage::Open(line) = &lane.stage {
            use crate::view;
            view::orders(desk, held, (at, &line.protocol.tags), h);
        }
    }
}

/// the desk row of each asker, three askers per seat
pub(super) fn held<'d, K, N, const D: bool, const F: bool>(
    rows: &[life::Row<'d, K, N>],
) -> Vec<Option<u32>>
where
    K: conn::Kind<'d, Protocol = Probe<D, F>>,
    N: worker::Nat,
{
    let rows = rows.iter().flat_map(|row| match row.seat() {
        Some(seat) => {
            let (_, (one, [two, three])) = &seat.keep;
            [one, two, three].map(|wait| Some(wait.spot.at.number()))
        }
        None => [None; 3],
    });
    rows.collect()
}

type Front<'d, K> = conn::Conns<'d, K, worker::Zero>;
type Pool<'d, K> = conn::Conns<'d, Carrier<'d>, worker::After<worker::Zero, Front<'d, K>>>;
pub(super) type Work<'r, 'd, K> = worker::Worker<'r, 'd, (Front<'d, K>, Pool<'d, K>), play::Engine>;
