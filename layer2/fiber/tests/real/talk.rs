use dope::timer;
use dope_fiber::{ask, place, time};
use dope_manifold::{desk, io, keep, worker};
use o3::proof::region;
use std::{cell, mem, net, ops, pin, task};

pub(super) struct Pool;

impl desk::Pool for Pool {
    type Query = u8;
    type Reply = ();
    type Fault = desk::Miss;
    type Pin = ();
    type Own = ();
    const DEPTH: usize = 4;
    const ENDLESS: bool = false;
    const MOST: u32 = 1000;
    const UP: usize = 0;
    const RETRY: desk::Retry = desk::Retry::new(timer::Span::ms(1), timer::Span::ms(1000));
    const WARM: bool = false;
}

#[derive(Default)]
pub(super) struct Seen {
    pub drops: cell::Cell<usize>,
    pub stuck: cell::Cell<bool>,
}

pub(super) struct Host<'d> {
    gate: dope_fiber::Gate<'d>,
    port: &'d ask::Port<'d, Pool>,
    pub seen: &'d Seen,
    pub turns: usize,
    pub ends: usize,
    pub last: Option<io::Cause<()>>,
    pub asks: usize,
    pub waits: Vec<usize>,
}

impl<'d> Host<'d> {
    pub(super) fn new(
        lease: &'d mut dope_fiber::Lease,
        seen: &'d Seen,
        seed: region::Sprout<'d, ()>,
        bed: &'d mut mem::MaybeUninit<ask::Port<'d, Pool>>,
    ) -> (Self, desk::Dial<'d, Pool>) {
        use dope::random::{Domain, Salt, Seed};
        let gate = dope_fiber::Gate::open(lease);
        let salt = Salt::from_seed(&Seed::from_bytes([1; 16]), Domain::new(*b"rowstest", 0));
        let (desk, dial) = dope_manifold::desk::Desk::open(seed.split().0, 1, salt, ());
        let host = Self {
            port: bed.write(ask::Port::new(&gate, desk)),
            gate,
            seen,
            turns: 0,
            ends: 0,
            last: None,
            asks: 0,
            waits: Vec::new(),
        };
        (host, dial)
    }

    pub(super) fn aim(&mut self, peer: net::SocketAddr) {
        use dope_manifold::desk::Lend;
        let desk = self.desk();
        let group = desk.group(0).expect("group");
        group.aim(desk, &[(&peer).into()], None);
    }
}

impl worker::Host for Host<'_> {
    type Log = ();
}

impl<'d> dope_fiber::Gated<'d> for Host<'d> {
    fn gate(&mut self) -> &mut dope_fiber::Gate<'d> {
        &mut self.gate
    }
}

impl<'d> desk::Lend<'d, Pool> for Host<'d> {
    fn desk(&mut self) -> &mut dope_manifold::desk::Desk<'d, Pool> {
        self.port.desk(&mut self.gate)
    }
}

impl<'d> ask::Ports<'d, ask::Port<'d, Pool>> for Host<'d> {
    fn port(&self) -> &'d ask::Port<'d, Pool> {
        self.port
    }
}

#[derive(Debug, PartialEq)]
pub(super) enum Fault {
    Late,
    Miss(desk::Miss),
    Full(ask::Full),
}

impl From<desk::Miss> for Fault {
    fn from(miss: desk::Miss) -> Self {
        Self::Miss(miss)
    }
}

impl From<ask::Full> for Fault {
    fn from(full: ask::Full) -> Self {
        Self::Full(full)
    }
}

impl From<time::Elapsed> for Fault {
    fn from(_: time::Elapsed) -> Self {
        Self::Late
    }
}

impl ask::Shape<Pool> for Pool {
    type Up = ask::Bare;
    type View<'l> = &'l [u8];
    type Owned = Vec<u8>;
    type Error = Fault;

    fn view((): (), bytes: &[u8]) -> Result<&[u8], Fault> {
        Ok(bytes)
    }

    fn to_owned(bytes: &[u8]) -> Result<Vec<u8>, Fault> {
        Ok(bytes.to_vec())
    }
}

pub(super) enum Text<'l> {
    Own(Vec<u8>),
    Lent(&'l [u8]),
}

#[derive(Default)]
struct Line(usize);

impl Line {
    fn find(&mut self, bytes: &[u8]) -> Option<usize> {
        let end = bytes[self.0..].iter().position(|&b| b == b'\n');
        let n = self.0;
        self.0 = if end.is_some() { 0 } else { bytes.len() };
        end.map(|i| n + i + 1)
    }
}

impl dope_fiber::Op for Line {
    type Output = Option<usize>;

    fn poll(
        mut self: pin::Pin<&mut Self>,
        turn: &mut dope_fiber::Turn<'_>,
    ) -> task::Poll<Self::Output> {
        let n = self.find(turn.io.input.bytes());
        if n.is_some() || turn.io.ended {
            return task::Poll::Ready(n);
        }
        turn.io.read();
        task::Poll::Pending
    }
}

struct Copy<'d>(usize, &'d Seen);

impl dope_fiber::Op for Copy<'_> {
    type Output = ();

    fn poll(mut self: pin::Pin<&mut Self>, turn: &mut dope_fiber::Turn<'_>) -> task::Poll<()> {
        let io = &mut turn.io;
        while self.0 != 0 {
            if io.input.is_empty() {
                assert!(!io.ended);
                io.read();
                return task::Poll::Pending;
            }
            let n = self.0.min(io.input.bytes().len());
            let n = match io.space.spare() {
                0 => n,
                left => n.min(left),
            };
            if io.space.put(&io.input.bytes()[..n]).is_err() {
                use dope_manifold::io::Tide;
                assert!(matches!(io.tide(), Tide::Busy));
                self.1.stuck.set(true);
                io.full();
                return task::Poll::Pending;
            }
            io.input.take(n).expect("copied");
            self.0 -= n;
        }
        task::Poll::Ready(())
    }
}

pub(super) fn bytes(n: usize) -> Vec<u8> {
    (0..n).map(|i| (i % 251) as u8).collect()
}

/// the command of a line: a word and a number
#[derive(Clone, Copy, PartialEq)]
enum Act {
    /// echoes this many bytes
    Echo,
    /// echoes the next line
    Line,
    /// sends this many bytes
    Bytes,
    /// a word after this many milliseconds
    Sleep,
    /// the same while reading
    Nap,
    /// a row from the database
    Row,
    /// a question without an answer, with a timeout
    Ask,
    /// the same without a timeout
    Stay,
}

impl Act {
    fn read(line: &[u8]) -> (Self, usize) {
        use std::str::from_utf8;
        let line = from_utf8(line).expect("text").trim_end();
        let (word, size) = line.split_once(' ').unwrap_or((line, "0"));
        let act = match word {
            "echo" => Self::Echo,
            "line" => Self::Line,
            "bytes" => Self::Bytes,
            "sleep" => Self::Sleep,
            "nap" => Self::Nap,
            "row" => Self::Row,
            "ask" => Self::Ask,
            "stay" => Self::Stay,
            _ => panic!("{line}"),
        };
        (act, size.parse().expect("size"))
    }
}

pub(super) struct Body<'d> {
    act: Act,
    size: usize,
    port: ask::Handle<Pool>,
    seen: &'d Seen,
}

impl Drop for Body<'_> {
    fn drop(&mut self) {
        self.seen.drops.set(self.seen.drops.get() + 1);
    }
}

impl place::Make for Body<'_> {
    type Input = Self;
    type Output<'l>
        = Text<'l>
    where
        Self: 'l;

    async fn make<'l>(body: Self, fiber: &'l mut dope_fiber::Frame) -> Text<'l>
    where
        Self: 'l,
    {
        use dope_fiber::Await;
        let text = match body.act {
            Act::Row => {
                return match body.port.ask(body.size as u8, Pool).wait(fiber).await {
                    Ok(bytes) => Text::Lent(bytes),
                    Err(fault) => Text::Own(format!("{fault:?}").into()),
                };
            }
            Act::Echo => {
                Copy(body.size, body.seen).wait(fiber).await;
                Vec::new()
            }
            Act::Line => {
                if let Some(n) = Line::default().wait(fiber).await {
                    Copy(n, body.seen).wait(fiber).await;
                }
                Vec::new()
            }
            Act::Sleep | Act::Nap => {
                use dope_fiber::time::sleep;
                sleep(timer::Span::ms(body.size as u64)).wait(fiber).await;
                b"s".to_vec()
            }
            Act::Ask | Act::Stay => {
                let ask = body.port.ask(0, Pool);
                let ask = if body.act == Act::Ask {
                    ask.timeout(timer::Span::ms(50))
                } else {
                    ask
                };
                assert_eq!(ask.wait(fiber).await, Err(Fault::Late));
                b"late".to_vec()
            }
            Act::Bytes => bytes(body.size),
        };
        Text::Own(text)
    }
}

pub(super) struct Tail {
    text: Vec<u8>,
    at: usize,
}

struct Show;

impl<'d> place::Show<Body<'d>> for Show {
    type Out = Tail;

    fn show<'l>(self, text: Text<'l>, turn: &mut dope_fiber::Turn<'_>) -> Tail
    where
        Body<'d>: 'l,
    {
        let bytes = match &text {
            Text::Own(text) => text,
            Text::Lent(bytes) => *bytes,
        };
        let at = bytes.len().min(turn.io.space.spare());
        assert!(turn.io.space.put(&bytes[..at]).is_ok());
        match text {
            Text::Own(text) => Tail { text, at },
            Text::Lent(bytes) => Tail {
                text: bytes[at..].to_vec(),
                at: 0,
            },
        }
    }
}

#[derive(Default)]
#[pin_project::pin_project(project = State)]
pub(super) enum Job<'d> {
    #[default]
    Blank,
    Runs(#[pin] place::Cell<'d, Body<'d>, { <Body as place::Make>::SIZE }>),
    Sends(Tail),
}

#[derive(Default)]
pub(super) struct Talk {
    line: Line,
    due: bool,
    looks: bool,
}

type Place<'d> = (desk::Wait<'d, Pool>, keep::Plain<ask::Owner>);

impl<'d> io::Protocol<'d> for Talk {
    type Host = Host<'d>;
    type Hold = ();
    type Work = (keep::Still<Job<'d>>, [Place<'d>; 1]);
    type Load = &'d [u8];
    type Error = ();
    const RX: usize = 16384;
    const TX: usize = Self::RX;
    const DUPLEX: bool = true;
    const FIRST: bool = false;

    fn open(_: &mut Self::Host, _: &mut (), _: io::Origin) -> Self {
        Self::default()
    }

    fn turn<'w, O: io::Out<'w, Self::Load>>(
        &mut self,
        io::Turn { host, work, io, .. }: io::Turn<'_, 'w, 'd, Self, O>,
    ) -> Result<io::Pause, ()> {
        use dope_manifold::io::Step;
        host.turns += 1;
        let (job, asks) = work.keep();
        let mut job = job.pin();
        if matches!(*job, Job::Blank) {
            let input = &mut io.input;
            let Some(n) = self.line.find(input.bytes()) else {
                return Ok(Step::Read.into());
            };
            let (act, size) = Act::read(input.take(n).expect("line"));
            self.looks = act == Act::Nap;
            job.set(Job::Runs(place::Cell::default()));
            if let State::Runs(cell) = job.as_mut().project() {
                cell.begin(Body {
                    act,
                    size,
                    port: host.port.handle(0),
                    seen: host.seen,
                });
            }
        }
        match job.as_mut().project() {
            State::Blank => panic!("missing job"),
            State::Runs(cell) => {
                use dope_fiber::{Gated, Lent, ask::Asks};
                use dope_manifold::{
                    desk::{Lend, Look},
                    keep::Use,
                };
                let table = <[Place<'d>; 1]>::table(host);
                let mut used = Use::Live;
                let time = (io.seen.now, io.seen.wake());
                let lent = Lent::on(io);
                let mut turn =
                    dope_fiber::Turn::new(time, lent, host.gate(), (&table, asks), &mut used);
                let poll = cell.poll(&mut turn, Show);
                if self.looks {
                    turn.io.read();
                }
                let took = turn.io.input.at();
                let rest = turn.rest();
                io.input.take((took - io.input.at()) as usize);
                self.due = !rest.due.is_none();
                asks.back(host);
                let [(wait, _)] = asks;
                if matches!(wait.look(host.desk()), Look::Busy(_)) {
                    use std::ptr::from_ref;
                    assert!(poll.is_pending(), "wait still busy after asks.back");
                    let at = from_ref(wait).addr();
                    if !host.waits.contains(&at) {
                        host.waits.push(at);
                    }
                    host.asks += 1;
                }
                let task::Poll::Ready(tail) = poll else {
                    return Ok(rest);
                };
                if tail.at == tail.text.len() {
                    return Ok(Step::Rest.into());
                }
                job.set(Job::Sends(tail));
            }
            State::Sends(tail) => {
                let text = dope_manifold::io::Text::Bytes(&tail.text, &mut tail.at);
                let sent = io.out.send(text);
                return Ok(sent.err().unwrap_or(Step::Rest).into());
            }
        }
        Ok(Step::Room.into())
    }

    fn late(&mut self, work: Option<&mut Self::Work>) -> ops::ControlFlow<()> {
        if work.is_some() && self.due {
            ops::ControlFlow::Continue(())
        } else {
            ops::ControlFlow::Break(())
        }
    }

    fn end(self, host: &mut Self::Host, cause: io::Cause<()>) {
        host.ends += 1;
        host.last = Some(cause);
    }
}
