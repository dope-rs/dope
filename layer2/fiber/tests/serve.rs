use dope::timer;
use dope_fiber::{place, time};
use dope_manifold::io;
use dope_test::play;
use std::{ops, pin, task};

pub mod stand;

#[derive(Default)]
struct Line(usize);

impl dope_fiber::Op for Line {
    type Output = Result<usize, Vec<u8>>;

    fn poll(
        mut self: pin::Pin<&mut Self>,
        turn: &mut dope_fiber::Turn<'_>,
    ) -> task::Poll<Self::Output> {
        let input = &mut turn.io.input;
        let bytes = input.bytes();
        if let Some(at) = bytes[self.0..].iter().position(|&b| b == b'\n') {
            task::Poll::Ready(Ok(self.0 + at + 1))
        } else if turn.io.ended {
            task::Poll::Ready(Err(input.take(bytes.len()).expect("last").to_vec()))
        } else {
            self.0 = bytes.len();
            turn.io.read();
            task::Poll::Pending
        }
    }
}

#[derive(Default)]
struct Front(Line);

impl dope_fiber::Await for Front {
    type Output<'l> = Option<&'l mut [u8]>;

    fn look<'l>(
        mut self: pin::Pin<&mut Self>,
        turn: &mut dope_fiber::Turn<'_>,
        loan: dope_fiber::Loan<'l>,
    ) -> task::Poll<Option<&'l mut [u8]>> {
        use dope_fiber::Op;
        let line = pin::Pin::new(&mut self.0).poll(turn);
        line.map(|line| turn.io.lend(line.ok()?, loan))
    }
}

struct Copy(usize);

impl dope_fiber::Op for Copy {
    type Output = ();

    fn poll(mut self: pin::Pin<&mut Self>, turn: &mut dope_fiber::Turn<'_>) -> task::Poll<()> {
        let io = &mut turn.io;
        while self.0 != 0 {
            let n = match io.space.spare() {
                0 => self.0,
                left => self.0.min(left),
            };
            if io.space.put(&io.input.bytes()[..n]).is_err() {
                io.full();
                return task::Poll::Pending;
            }
            io.input.take(n).expect("copied");
            self.0 -= n;
        }
        task::Poll::Ready(())
    }
}

enum Case {
    Echo,
    Lend,
    Sleep,
    Slow(Nap),
    First,
    Both,
    Reply(Vec<u8>),
}

enum Nap {
    Sleep,
    Limit,
    End,
}

struct Never;

impl dope_fiber::Op for Never {
    type Output = Result<(), time::Elapsed>;

    fn poll(self: pin::Pin<&mut Self>, _: &mut dope_fiber::Turn<'_>) -> task::Poll<Self::Output> {
        task::Poll::Pending
    }
}

const LIMIT: timer::Span = timer::Span::ms(50);
const NAP: timer::Span = timer::Span::ms(10);

impl place::Make for Case {
    type Input = Self;
    type Output<'l> = Vec<u8>;

    async fn make<'l>(case: Self, fiber: &'l mut dope_fiber::Frame) -> Vec<u8>
    where
        Self: 'l,
    {
        use dope_fiber::{Await, Op, several::Either};
        match case {
            Self::Echo => loop {
                match Line::default().wait(fiber).await {
                    Ok(n) => Copy(n).wait(fiber).await,
                    Err(last) => return last,
                }
            },
            Self::Lend => {
                let mut text = Vec::new();
                while let Some(line) = Front::default().wait(fiber).await {
                    line.reverse();
                    text.extend_from_slice(line);
                }
                return text;
            }
            Self::Sleep => time::sleep(LIMIT).wait(fiber).await,
            Self::Slow(nap) => {
                let come = timer::Tick::now();
                while timer::Tick::now().since(come) < timer::Span::ms(5) {}
                let begun = timer::Tick::now();
                let late = Err(time::Elapsed { sent: false });
                match nap {
                    Nap::Sleep => time::sleep(NAP).wait(fiber).await,
                    Nap::Limit => assert_eq!(Never.timeout(NAP).wait(fiber).await, late),
                    Nap::End => {
                        use dope_fiber::time::Deadline;
                        let end = Deadline::after(NAP).wait(fiber).await;
                        assert_eq!(Never.timeout_at(end).wait(fiber).await, late);
                    }
                }
                let took = timer::Tick::now().ns() - begun.ns();
                return took.to_le_bytes().to_vec();
            }
            Self::First => match Line::default().select(time::sleep(LIMIT)).wait(fiber).await {
                Either::Left(n) => Copy(n.expect("line")).wait(fiber).await,
                Either::Right(()) => return b"late".to_vec(),
            },
            Self::Both => {
                Copy(1).select(Line::default()).wait(fiber).await;
            }
            Self::Reply(text) => return text,
        }
        Vec::new()
    }
}

struct Write;

impl place::Show<Case> for Write {
    type Out = Talk;

    fn show<'l>(self, text: Vec<u8>, turn: &mut dope_fiber::Turn<'_>) -> Talk
    where
        Case: 'l,
    {
        let at = text.len().min(turn.io.space.spare());
        assert!(turn.io.space.put(&text[..at]).is_ok());
        Talk::Send { text, at }
    }
}

enum Talk {
    Both,
    Body(pin::Pin<Box<place::Cell<'static, Case, { <Case as place::Make>::SIZE }>>>),
    Send { text: Vec<u8>, at: usize },
}

impl Talk {
    fn body(case: Case) -> Self {
        let mut cell = Box::pin(place::Cell::default());
        cell.as_mut().begin(case);
        Self::Body(cell)
    }
}

impl<'d> io::Protocol<'d> for Talk {
    type Host = stand::Host<'d, Option<Case>>;
    type Hold = ();
    type Work = ();
    type Load = &'d [u8];
    type Error = ();
    const RX: usize = stand::PAGE;
    const TX: usize = stand::PAGE;
    const DUPLEX: bool = true;
    const FIRST: bool = true;

    fn open(host: &mut Self::Host, _: &mut (), _: io::Origin) -> Self {
        match host.1.take().expect("case") {
            Case::Both => Self::Both,
            case => Self::body(case),
        }
    }

    fn late(&mut self, work: Option<&mut Self::Work>) -> ops::ControlFlow<()> {
        if work.is_some() && matches!(self, Self::Body(_)) {
            ops::ControlFlow::Continue(())
        } else {
            ops::ControlFlow::Break(())
        }
    }

    fn end(self, _: &mut Self::Host, cause: io::Cause<()>) {
        assert_eq!(cause, io::Cause::Peer);
    }

    fn turn<'w, O: io::Out<'w, Self::Load>>(
        &mut self,
        io::Turn { host, io, .. }: io::Turn<'_, 'w, 'd, Self, O>,
    ) -> Result<io::Pause, ()> {
        use dope_manifold::io::Step;
        if matches!(self, Self::Both) {
            if io.input.is_empty() {
                return Ok(Step::Read.into());
            }
            assert!(io.out.space().put(&[b'y'; stand::PAGE]).is_ok());
            *self = Self::body(Case::Both);
        }
        if let Self::Body(cell) = self {
            use dope_fiber::{Lent, ask::Asks as _};
            use dope_manifold::keep::Use;
            let (table, mut asks, mut used) = (<()>::table(host), (), Use::Live);
            let time = (io.seen.now, io.seen.wake());
            let lent = Lent::on(io);
            let mut turn =
                dope_fiber::Turn::new(time, lent, &mut host.0, (&table, &mut asks), &mut used);
            let poll = cell.as_mut().poll(&mut turn, Write);
            let took = turn.io.input.at();
            let rest = turn.rest();
            io.input.take((took - io.input.at()) as usize);
            let task::Poll::Ready(send) = poll else {
                return Ok(rest);
            };
            *self = send;
        } else if let Self::Send { text, at } = self {
            use dope_manifold::io::Text;
            if let Err(step) = io.out.send(Text::Bytes(text, at)) {
                return Ok(step.into());
            }
        }
        Ok(match self {
            Self::Send { text, at } if *at < text.len() => Step::Room,
            _ => Step::Rest,
        }
        .into())
    }
}

fn said(case: Case, mut input: &[u8], land: usize, send: usize) -> Vec<u8> {
    stand::run::<Talk, _, _>(Some(case), |mut row| {
        let net = row.net.clone();
        let mut output = Vec::new();
        let mut ended = false;
        for _ in 0..=2 * input.len() + 1 {
            row.pass();
            if net.at(stand::SLOT).is_flying(play::What::Send) {
                let bytes = net.at(stand::SLOT).sent(send);
                assert!(!bytes.is_empty());
                output.extend(bytes);
            } else if net.at(stand::SLOT).is_flying(play::What::Recv) {
                assert!(!ended);
                ended = input.is_empty();
                let n = input.len().min(land).min(net.at(stand::SLOT).room());
                assert!(ended || n > 0);
                net.at(stand::SLOT).bytes(&input[..n]);
                input = &input[n..];
            } else {
                assert!(ended && net.at(stand::SLOT).is_flying(play::What::Accept));
                return output;
            }
        }
        panic!("no progress")
    })
}

#[test]
fn echo() {
    let mut text = Vec::new();
    for i in 0..200 {
        use std::iter::repeat_n;
        let len = if i % 10 == 0 { 300 - i } else { i % 10 - 1 };
        text.extend(repeat_n(b'a' + (i % 26) as u8, len));
        text.push(b'\n');
    }
    for land in (1..=9).chain([4096]) {
        for send in [1, 7, 4096] {
            assert_eq!(said(Case::Echo, &text, land, send), text);
        }
    }
}

#[test]
fn lend() {
    for land in 1..=9 {
        let text = said(Case::Lend, b"one\ntwo\nthree\nrest", land, 7);
        assert_eq!(text, b"\neno\nowt\neerht");
    }
}

#[test]
fn sleep() {
    stand::run::<Talk, _, _>(Some(Case::Sleep), |mut row| {
        let span = row.pass();
        assert_eq!(span, stand::ZERO.after(LIMIT).rest(stand::ZERO));
        assert!(!row.net.at(stand::SLOT).is_flying(play::What::Recv));
        let end = dope_test::Clock::end(stand::ZERO, span);
        assert_eq!(end, dope_test::Clock::tick(51));
        row.work.bell.wake(0).wake();
        row.now = dope_test::Clock::at(end.ns() - 1);
        assert_eq!(row.pass(), timer::Span::ms(1));
        assert!(!row.net.at(stand::SLOT).is_flying(play::What::Recv));
        stand::rest(&mut row, end);
    });
}

/// a wait starts at its `await`, not at the start of the turn
#[test]
fn slow() {
    for nap in [Nap::Sleep, Nap::Limit, Nap::End] {
        stand::run::<Talk, _, _>(Some(Case::Slow(nap)), |mut row| {
            while !row.net.at(stand::SLOT).is_flying(play::What::Send) {
                row.now = timer::Tick::now();
                row.pass();
            }
            let took = row.net.at(stand::SLOT).sent(usize::MAX);
            let took = u64::from_le_bytes(took.try_into().expect("a time"));
            assert!(took >= NAP.get() * 1_000_000, "{took} ns are no {NAP:?}");
        });
    }
}

#[test]
fn first() {
    for line in [true, false] {
        stand::run::<Talk, _, _>(Some(Case::First), |mut row| {
            let span = row.pass();
            assert!(row.net.at(stand::SLOT).is_flying(play::What::Recv));
            assert_eq!(span, stand::ZERO.after(LIMIT).rest(stand::ZERO));
            let end = dope_test::Clock::end(stand::ZERO, span);
            if line {
                row.net.at(stand::SLOT).bytes(b"now\n");
            } else {
                row.now = end;
            }
            row.pass();
            assert_eq!(
                row.net.at(stand::SLOT).sent(usize::MAX),
                if line { b"now\n" } else { b"late" }
            );
            stand::rest(&mut row, end);
        });
    }
}

#[test]
fn both() {
    stand::run::<Talk, _, _>(Some(Case::Both), |mut row| {
        row.pass();
        row.net.at(stand::SLOT).bytes(b"x");
        row.pass();
        assert!(row.net.at(stand::SLOT).is_flying(play::What::Recv));
        assert_eq!(
            row.net.at(stand::SLOT).sent(stand::PAGE),
            [b'y'; stand::PAGE]
        );
        row.pass();
        assert_eq!(row.net.at(stand::SLOT).sent(stand::PAGE), b"x");
        stand::rest(&mut row, stand::ZERO);
    });
}

#[test]
fn ended() {
    assert_eq!(said(Case::Echo, b"partial", 2, 1), b"partial");
}

#[test]
fn reply() {
    let text: Vec<_> = (0..1700).map(|i| (i % 251) as u8).collect();
    stand::run::<Talk, _, _>(Some(Case::Reply(text.clone())), |mut row| {
        for page in text.chunks(stand::PAGE) {
            for chunk in page.chunks(7) {
                row.pass();
                assert_eq!(row.net.at(stand::SLOT).sent(7), chunk);
            }
        }
        stand::rest(&mut row, stand::ZERO);
    });
}
