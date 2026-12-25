use crate::{
    app, codec,
    fiber::{self, board},
    stream,
};
use dope::timer;
use dope_fiber::file::pipe;
use dope_manifold::{io, keep, log, post, worker};
use dope_sys::socket::addr;
use std::{cell, convert, marker, ops, rc};

/// the state of one stream: its pipe, once it has had a turn
pub(super) type Work = keep::Plain<Option<pipe::End>>;
type Slot = keep::Slot<Work, stream::Flow>;

/// the host of the endpoint, which is not that of the program; `L` is the program's log
pub(super) struct Host<L> {
    pub(super) stock: keep::Stock<Slot>,
    /// places for streams in a connection
    pub(super) places: usize,
    /// datagrams of all connections that wait for a packet
    pub(super) waits: rc::Rc<cell::Cell<usize>>,
    pub(super) board: rc::Rc<board::Board>,
    pub(super) log: marker::PhantomData<L>,
}

impl<L: log::Log> worker::Host for Host<L> {
    type Log = L;
}

impl<L> keep::Lent<Slot> for Host<L> {
    fn stock(&mut self) -> &mut keep::Stock<Slot> {
        &mut self.stock
    }
}

pub(super) struct Pace<I, O>(marker::PhantomData<(I, O)>);

impl<I: fiber::Terms, O: fiber::Terms> Pace<I, O> {
    const GUEST: app::Limits = Self::pick(I::LIMITS, O::LIMITS);
    const PEER: app::Limits = Self::pick(O::LIMITS, I::LIMITS);

    /// nobody is granted anything: then nobody comes by that way, and one set is enough
    const fn pick(own: app::Limits, other: app::Limits) -> app::Limits {
        if own.data[0] == 0 { other } else { own }
    }
}

impl<I: fiber::Terms, O: fiber::Terms> io::Pace for Pace<I, O> {
    const IDLE: timer::Span = Self::GUEST.idle;
    const WAIT: timer::Span = timer::Span::NEVER;
}

/// a connection whose streams are pipes
pub(super) struct Talk<I, O, L> {
    link: rc::Rc<fiber::conn::Link>,
    /// streams of ours before their first turn
    fresh: Vec<(stream::Id, pipe::End)>,
    /// the code with which the peer has just given up a stream
    code: Option<u64>,
    terms: marker::PhantomData<(I, O, L)>,
}

impl<'d, I: fiber::Terms, O: fiber::Terms, L: log::Log> io::Protocol<'d> for Talk<I, O, L> {
    type Host = Host<L>;
    type Hold = app::Hold;
    type Work = Work;
    type Load = &'d [u8];
    type Error = convert::Infallible;
    const RX: usize = 1024;
    const TX: usize = 16384;
    const DUPLEX: bool = true;
    const FIRST: bool = false;

    fn open(host: &mut Host<L>, hold: &mut app::Hold, from: io::Origin<'_>) -> Self {
        use crate::fiber::{
            Conn,
            conn::{Mails, Streams},
        };
        let board = &*host.board;
        let [streams, _] = app::Limits::of::<Self>(hold.side).streams;
        let link = rc::Rc::new(fiber::conn::Link {
            peer: from.peer.map(|peer| peer.into_std()),
            streams: Streams {
                has_own: host.places > streams.into(),
                ..Streams::default()
            },
            mails: Mails {
                waits: host.waits.clone(),
                ..Mails::default()
            },
            ..fiber::conn::Link::default()
        });
        let conn = Conn(link.clone());
        match hold.side {
            stream::Side::Client => board.answer(hold.dial, Ok(conn)),
            stream::Side::Server => {
                board.come.guests.borrow_mut().push_back(conn);
                board.come.door.notify_one();
            }
        }
        Self {
            link,
            fresh: Vec::new(),
            code: None,
            terms: marker::PhantomData,
        }
    }

    fn turn<'w, W: io::Out<'w, Self::Load>>(
        &mut self,
        io::Turn { hold, work, io, .. }: io::Turn<'_, 'w, 'd, Self, W>,
    ) -> Result<io::Pause, Self::Error> {
        self.code = None;
        let end = work.keep().0.get_or_insert_with(|| {
            use dope_fiber::file::pipe::Pipe;
            if let Some(at) = self.fresh.iter().position(|own| own.0 == hold.id) {
                return self.fresh.swap_remove(at).1;
            }
            let (pipe, end) = Pipe::pair();
            self.link.streams.come.borrow_mut().push_back(pipe);
            self.link.news.notify_waiters();
            end
        });
        let (step, told) = end.turn(io);
        if told.stop {
            hold.stop(codec::Varint::ZERO);
        }
        if told.reset {
            hold.reset(codec::Varint::ZERO);
        }
        Ok(step.into())
    }

    fn lost(
        &mut self,
        _: &mut app::Hold,
        work: &mut Work,
        _: &mut Host<L>,
    ) -> ops::ControlFlow<()> {
        if let Some(end) = work.0.take() {
            use dope_fiber::file::pipe::Cut;
            end.cut(self.code.take().map_or(Cut::Lost, Cut::Code));
        }
        ops::ControlFlow::Break(())
    }
}

impl<'d, I: fiber::Terms, O: fiber::Terms, L: log::Log> app::App<'d> for Talk<I, O, L> {
    type Path = addr::Internet;
    type Pace = Pace<I, O>;
    const STREAMS: [u16; 2] = {
        assert!(
            I::LIMITS.streams[1] == 0 && O::LIMITS.streams[1] == 0,
            "a pipe goes both ways: no unidirectional streams"
        );
        Self::Pace::GUEST.streams
    };
    const DATA: [u32; 2] = Self::Pace::GUEST.data;
    const DATAGRAM: u16 = Self::Pace::GUEST.datagram;
    /// a packet of Ethernet over IPv4
    const MTU: u16 = 1472;
    const HELD: bool = true;
    const DIAL: app::Limits = Self::Pace::PEER;

    fn run<M: post::Post<'d>>(
        &mut self,
        host: &mut Host<L>,
        conn: &mut app::Conn<'_, 'd, Self, M>,
    ) -> Result<timer::Due, io::Step> {
        let fiber::conn::Link { streams, mails, .. } = &*self.link;
        self.link.bell.register(conn.wake());
        mails.room.set(conn.room());
        let mut asks = streams.asks.borrow_mut();
        while !asks.is_empty() {
            use crate::stream::Dir;
            // at the peer's limit it is asked again in the next turn
            let Some(id) = conn.open(host, Dir::Bi) else {
                break;
            };
            self.fresh.extend(asks.pop_front().map(|end| (id, end)));
        }
        let mut go = mails.go.borrow_mut();
        while let Some(bytes) = go.front() {
            match conn.datagram(bytes.len()) {
                Ok(mut space) => {
                    let _ = space.put(bytes);
                }
                // no packet of this road will ever hold it
                Err(io::Step::Stuck) => {}
                Err(step) => return Err(step),
            }
            go.pop_front();
            mails.waits.set(mails.waits.get() - 1);
        }
        if let Some(code) = self.link.close.get() {
            conn.close(code.into());
        }
        Ok(timer::Due::NONE)
    }

    fn datagram(
        &mut self,
        _: &mut Host<L>,
        _: timer::Tick,
        bytes: &mut [u8],
    ) -> Result<(), Self::Error> {
        use crate::fiber::MAILS;
        let mut come = self.link.mails.come.borrow_mut();
        if come.len() < MAILS {
            come.push_back(bytes.to_vec());
            self.link.news.notify_waiters();
        }
        Ok(())
    }

    fn reset(
        &mut self,
        _: &mut Host<L>,
        _: timer::Tick,
        _: stream::Id,
        code: codec::Varint,
    ) -> Result<(), Self::Error> {
        self.code = Some(code.get());
        Ok(())
    }

    fn stop(
        &mut self,
        _: &mut Host<L>,
        _: timer::Tick,
        _: stream::Id,
        code: codec::Varint,
    ) -> Result<(), Self::Error> {
        self.code = Some(code.get());
        Ok(())
    }

    fn code(_: io::Cause<&Self::Error>) -> codec::Varint {
        codec::Varint::ZERO
    }

    fn closed(
        app: Option<Self>,
        host: &mut Host<L>,
        hold: &app::Hold,
        how: app::Closed<Self::Error>,
    ) -> ops::ControlFlow<()> {
        use crate::fiber::Over;
        let over = Over::from(how);
        match app {
            None if hold.side == stream::Side::Client => host.board.answer(hold.dial, Err(over)),
            None => {}
            Some(talk) if over == Over::Local => {
                // its last packet is written and not yet with the kernel: said in the next turn
                host.board.parting.borrow_mut().push(talk.link);
                host.board.bell.wake();
            }
            Some(talk) => talk.link.end(over),
        }
        ops::ControlFlow::Break(())
    }
}
