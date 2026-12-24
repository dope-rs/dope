use crate::{askers, pools, world};
use dope::{timer, wake};
use dope_manifold::{conn, desk, io};
use std::{marker, net};

/// a lane that sends its orders by number and records them in its `Line`
pub(super) struct Link<U> {
    from: net::SocketAddr,
    /// the index of its `Line`, known from its first turn on
    row: Option<usize>,
    /// a frame that is not complete
    head: Option<Head>,
    /// takes no question before the next `HELLO`
    is_mute: bool,
    pool: marker::PhantomData<fn(U)>,
}

struct Head {
    what: u8,
    number: usize,
    word: u8,
    left: usize,
}

/// one row of lanes: its orders, and what happened there
pub(super) struct Line<'d, U: desk::Pool> {
    /// the running orders, by number
    pub(super) tags: Vec<Option<desk::Tag<'d, U>>>,
    pub(super) wake: Option<wake::Wake<'d>>,
    /// its group and its number there, as of its last turn
    pub(super) serves: usize,
    pub(super) number: Option<u32>,
    pub(super) book: Book,
}

/// the events of a row
#[derive(Default)]
pub(super) struct Book {
    pub(super) turns: usize,
    /// the peer of each connection
    pub(super) peers: Vec<net::SocketAddr>,
    /// orders whose askers left
    pub(super) gone: Vec<u8>,
    /// the reasons of askers that kept the lane and left
    pub(super) resets: Vec<u8>,
    /// the answer to each request to close
    pub(super) quits: Vec<bool>,
    /// how often input had to wait
    pub(super) stops: usize,
    /// what it saw for its own questions
    pub(super) sees: Vec<askers::Seen>,
    pub(super) ends: Vec<io::Cause<dope_manifold::io::Step>>,
}

/// why `hear` returned
enum Heard {
    All,
    /// input waits until the page is read
    Stop,
    /// the lane has a question of its own
    Want(u8),
    Bye,
}

impl<U: desk::Pool> Default for Line<'_, U> {
    fn default() -> Self {
        Self {
            tags: (0..U::DEPTH).map(|_| None).collect(),
            wake: None,
            serves: 0,
            number: None,
            book: Book::default(),
        }
    }
}

impl<U: pools::Bytes> Link<U> {
    /// the row of this bell
    fn row<'d>(&mut self, host: &mut world::Host<'d, U>, wake: wake::Wake<'d>) -> usize {
        *self.row.get_or_insert_with(|| {
            use dope::wake::At;
            let mut rows = (0..).map(At::from);
            let row = rows.position(|at| at == wake.at).expect("a row");
            host.lines[row].wake = Some(wake);
            host.lines[row].book.peers.push(self.from);
            row
        })
    }

    /// reads all frames
    fn hear<'d>(
        &mut self,
        hold: &mut desk::Lane<'d, U>,
        host: &mut world::Host<'d, U>,
        row: usize,
        input: &mut io::Input<'_>,
    ) -> Result<Heard, dope_manifold::io::Step> {
        use crate::far::{AGAIN, BYE, DONE, FAIL, HELLO, LAST, LATE, LOSE, PART, QUIT, WANT};
        let line = &mut host.lines[row];
        loop {
            let head = match &mut self.head {
                Some(head) => head,
                None => {
                    use crate::far::HEAD;
                    let Some(&mut [what, number, word, size]) = input.take(HEAD) else {
                        return Ok(Heard::All);
                    };
                    self.head.insert(Head {
                        what,
                        number: number.into(),
                        word,
                        left: size.into(),
                    })
                }
            };
            if host.law.is_slow && input.bytes().len() < head.left {
                return Ok(Heard::All);
            }
            while head.left != 0 && !input.is_empty() {
                let count = head.left.min(input.bytes().len()).min(host.law.piece);
                let tag = line.tags[head.number].as_ref().expect("an order");
                if tag.open(&mut host.desk).part(input, count).is_err() {
                    line.book.stops += 1;
                    return Ok(Heard::Stop);
                }
                head.left -= count;
            }
            if head.left != 0 {
                return Ok(Heard::All);
            }
            let Head {
                what, number, word, ..
            } = self.head.take().expect("one that is whole");
            let mut order = || line.tags[number].take().expect("an order");
            match what {
                PART => {}
                DONE => order().done(&mut host.desk, word),
                FAIL => order().fail(&mut host.desk, desk::Miss::Lost),
                AGAIN => order().again(&mut host.desk, desk::Miss::Lost),
                LOSE => order().lose(&mut host.desk, desk::Miss::Long),
                HELLO => {
                    hold.clean(&mut host.desk);
                    self.is_mute = false;
                }
                LATE => {
                    hold.late(&mut host.desk);
                    self.is_mute = true;
                }
                LAST => hold.last(&mut host.desk),
                QUIT => {
                    let is_free = hold.quit(&mut host.desk).is_ok();
                    line.book.quits.push(is_free);
                    if is_free {
                        return Ok(Heard::Bye);
                    }
                }
                WANT => return Ok(Heard::Want(word)),
                BYE => return Ok(Heard::Bye),
                _ => return Err(dope_manifold::io::Step::Stuck),
            }
        }
    }

    /// takes as many questions as it may
    fn serve<'w, 'd, O: io::Out<'w, &'d [u8]>>(
        &self,
        hold: &mut desk::Lane<'d, U>,
        host: &mut world::Host<'d, U>,
        row: usize,
        wire: &mut io::Io<'w, 'd, O>,
    ) -> Result<(), dope_manifold::io::Step> {
        while !self.is_mute
            && let Some(next) = hold.pull(&mut host.desk, wire.seen.wake())
        {
            use crate::pools::{BAD, FEW};
            use dope_manifold::desk::Next;
            let mut pull = match next {
                Next::Query(pull) => pull,
                Next::Reset(why) => {
                    host.lines[row].book.resets.push(why);
                    if !host.law.is_lazy {
                        hold.clean(&mut host.desk);
                    }
                    continue;
                }
            };
            if host.law.is_coy && host.drops.insert(*pull.ask().query) {
                continue;
            }
            match *pull.ask().query {
                BAD => {
                    pull.refuse(desk::Miss::Long);
                    continue;
                }
                FEW => pull.most(3),
                _ => {}
            }
            let pull = pull.slot();
            let number = pull.number();
            let text = text(number, &pull.ask(), host.law.most);
            if wire.out.space().put(text.as_bytes()).is_err() {
                return Err(wire.out.tide().full());
            }
            let (tag, query) = pull.mark(host.law.most);
            host.takes.push(row);
            if let Some(body) = host.body.take() {
                use dope_manifold::io::Text;
                wire.out.send(Text::Load(&mut body.into()))?;
            }
            if host.law.is_echo {
                tag.done(&mut host.desk, query);
            } else {
                host.lines[row].tags[usize::from(number)] = Some(tag);
            }
            if host.law.cut == Some(host.takes.len()) {
                return Err(dope_manifold::io::Step::Stuck);
            }
        }
        Ok(())
    }
}

/// a question on the wire: number, query, bytes, and `+` if more may follow
fn text(number: u8, ask: &desk::Ask<'_, impl pools::Bytes>, most: usize) -> String {
    let bytes = &ask.bytes[..ask.bytes.len().min(most)];
    let bytes = str::from_utf8(bytes).expect("text");
    let space = if bytes.is_empty() { "" } else { " " };
    let more = if ask.is_fin { "" } else { "+" };
    format!("{number}:{}{space}{bytes}{more}\n", ask.query)
}

impl<'d, U: pools::Bytes> io::Protocol<'d> for Link<U> {
    type Host = world::Host<'d, U>;
    type Hold = desk::Lane<'d, U>;
    /// a question of its own
    type Work = desk::Wait<'d, U>;
    type Load = &'d [u8];
    type Error = dope_manifold::io::Step;
    const RX: usize = 256;
    const TX: usize = 16 << 10;
    const DUPLEX: bool = true;
    const FIRST: bool = true;

    fn open(host: &mut Self::Host, _: &mut Self::Hold, from: io::Origin) -> Self {
        Self {
            from: from.peer.expect("whom it was dialled to").into_std(),
            row: None,
            head: None,
            is_mute: host.law.is_shy,
            pool: marker::PhantomData,
        }
    }

    fn turn<'w, O: io::Out<'w, Self::Load>>(
        &mut self,
        io::Turn {
            hold,
            mut work,
            host,
            io,
        }: io::Turn<'_, 'w, 'd, Self, O>,
    ) -> Result<io::Pause, dope_manifold::io::Step> {
        use crate::askers::look;
        use dope_manifold::keep::Work;
        let wake = io.seen.wake();
        let row = self.row(host, wake);
        host.lines[row].book.turns += 1;
        loop {
            match self.hear(hold, host, row, &mut io.input)? {
                Heard::All => break,
                Heard::Stop => return Ok(dope_manifold::io::Step::Wait.into()),
                Heard::Want(query) => {
                    let (seen, sight) = look(work.lend().keep(), &host.desk);
                    host.lines[row].book.sees.push(seen);
                    let idle = sight.ok().expect("one question at a time");
                    idle.keep(7).ask(&mut host.desk, wake, query);
                }
                Heard::Bye => return Ok(dope_manifold::io::Step::Close.into()),
            }
        }
        while let Some(number) = hold.gone(&mut host.desk) {
            host.lines[row].book.gone.push(number);
        }
        self.serve(hold, host, row, io)?;
        let line = &mut host.lines[row];
        (line.serves, line.number) = (hold.serves(&host.desk), hold.number(&host.desk));
        // work kept in this turn shows only after another `lend`
        let mut work = work.lend();
        if let Work::Kept(wait) = &mut work {
            match look(wait, &host.desk) {
                (askers::Seen::Busy, _) => return Ok(dope_manifold::io::Step::Wait.into()),
                (seen, Err(busy)) => {
                    line.book.sees.push(seen);
                    busy.end();
                }
                (_, Ok(_)) => {}
            }
        }
        Ok(if self.head.is_some() || matches!(work, Work::Kept(_)) {
            dope_manifold::io::Step::Read
        } else {
            dope_manifold::io::Step::Rest
        }
        .into())
    }

    fn end(self, host: &mut Self::Host, cause: io::Cause<dope_manifold::io::Step>) {
        let line = &mut host.lines[self.row.expect("a turn before its end")];
        line.tags.fill_with(|| None);
        line.book.ends.push(cause);
    }
}

impl<'d, U: pools::Bytes> desk::Carry<'d, U> for Link<U> {
    fn blame(cause: io::Cause<&dope_manifold::io::Step>) -> desk::Miss {
        match cause {
            io::Cause::Native(code) => desk::Miss::Refused(code),
            io::Cause::Protocol(_) => desk::Miss::Long,
            _ => desk::Miss::Lost,
        }
    }
}

/// only the dialling has time limits
impl<U> io::Pace for Link<U> {
    const READ: timer::Span = timer::Span::NEVER;
    const WAIT: timer::Span = timer::Span::NEVER;
    const SEND: timer::Span = timer::Span::NEVER;
    const SHUT: Option<timer::Span> = None;
}

impl<'d, U: pools::Bytes> conn::Kind<'d> for Link<U> {
    type Protocol = Self;
    type Intake = conn::Own<100>;
    type Pace = Self;
    type Door = desk::Dial<'d, U>;
    const BESIDE: bool = true;
}
