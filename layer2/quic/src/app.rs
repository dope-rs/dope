use crate::{
    codec,
    endpoint::{self, net},
    stream,
};
use dope::{queue, timer, wake};
use dope_manifold::{io, keep, post, worker};
use dope_sys::socket::addr;
use std::{ops, time};

/// a network path: the peer's address, and a prefix in front of every packet
pub trait Path: Copy + Eq {
    /// largest prefix in bytes
    const HEAD: usize;

    /// the path a datagram came by, and the length of its prefix
    fn read(from: addr::Internet, bytes: &[u8]) -> Option<(Self, usize)>;
    fn head(&self) -> &[u8];
    fn address(&self) -> addr::Internet;
    /// same host: round-trip time and congestion window are kept
    fn is_near(&self, other: &Self) -> bool;
}

impl Limits {
    pub(crate) const fn guest<'d, A: App<'d>>() -> Self {
        Self {
            streams: A::STREAMS,
            data: A::DATA,
            datagram: A::DATAGRAM,
            idle: <A::Pace as io::Pace>::IDLE,
        }
    }

    const fn is_same(self, other: Self) -> bool {
        self.streams[0] == other.streams[0]
            && self.streams[1] == other.streams[1]
            && self.data[0] == other.data[0]
            && self.data[1] == other.data[1]
            && self.datagram == other.datagram
            && self.idle.get() == other.idle.get()
    }

    /// those of a connection of which we are this side; constants where both sides grant the same
    #[inline(always)]
    pub(crate) const fn of<'d, A: App<'d>>(side: stream::Side) -> Self {
        if const { Self::guest::<A>().is_same(A::DIAL) } {
            return const { Self::guest::<A>() };
        }
        match side {
            stream::Side::Server => const { Self::guest::<A>() },
            stream::Side::Client => A::DIAL,
        }
    }
}

impl Path for addr::Internet {
    const HEAD: usize = 0;

    fn read(from: addr::Internet, _: &[u8]) -> Option<(Self, usize)> {
        Some((from, 0))
    }

    fn head(&self) -> &[u8] {
        &[]
    }

    fn address(&self) -> addr::Internet {
        *self
    }

    fn is_near(&self, other: &Self) -> bool {
        self.into_std().ip() == other.into_std().ip()
    }
}

/// what a peer may open and send, and how long it may be silent
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Limits {
    /// streams it may have open: bidirectional, unidirectional
    pub streams: [u16; 2],
    /// receive windows in bytes: per stream, per connection
    pub data: [u32; 2],
    /// largest DATAGRAM frame accepted, 0 for none (RFC 9221, 3)
    pub datagram: u16,
    pub idle: timer::Span,
}

/// the protocol of an endpoint: one value per connection, one turn per stream
pub trait App<'d>:
    io::Protocol<
        'd,
        Hold = Hold,
        Host: worker::Host + keep::Lent<keep::Slot<<Self as io::Protocol<'d>>::Work, stream::Flow>>,
    >
{
    type Path: Path;
    type Pace: io::Pace;
    /// streams a peer may have open: bidirectional, unidirectional
    const STREAMS: [u16; 2];
    /// receive windows in bytes: per stream, per connection
    const DATA: [u32; 2];
    /// largest DATAGRAM frame accepted, 0 for none (RFC 9221, 3)
    const DATAGRAM: u16;
    /// largest packet in bytes, prefix included
    const MTU: u16;
    /// whether an open connection keeps its place when all are taken, and a newcomer is refused
    const HELD: bool = false;
    /// for the peers that we dial, if they may do other things than our guests
    const DIAL: Limits = Limits {
        streams: Self::STREAMS,
        data: Self::DATA,
        datagram: Self::DATAGRAM,
        idle: <Self::Pace as io::Pace>::IDLE,
    };

    /// counters for packets that no connection accepted
    fn tally<'h>(_: &'h mut Self::Host) -> Option<&'h mut endpoint::Tally>
    where
        'd: 'h,
    {
        None
    }

    /// called once per pass, before its packets and turns
    fn land(_: &mut Self::Host, _: timer::Tick) {}

    /// the connection's own turn, returns when it wants the next
    fn run<I: post::Post<'d>>(
        &mut self,
        _: &mut Self::Host,
        _: &mut Conn<'_, 'd, Self, I>,
    ) -> Result<timer::Due, io::Step> {
        Ok(timer::Due::NONE)
    }

    /// a datagram arrived
    fn datagram(
        &mut self,
        _: &mut Self::Host,
        _: timer::Tick,
        _: &mut [u8],
    ) -> Result<(), Self::Error> {
        Ok(())
    }

    /// the peer reset its side of the stream
    fn reset(
        &mut self,
        _: &mut Self::Host,
        _: timer::Tick,
        _: stream::Id,
        _: codec::Varint,
    ) -> Result<(), Self::Error> {
        Ok(())
    }

    /// the peer asked us to stop sending
    fn stop(
        &mut self,
        _: &mut Self::Host,
        _: timer::Tick,
        _: stream::Id,
        _: codec::Varint,
    ) -> Result<(), Self::Error> {
        Ok(())
    }

    /// the error code sent to the peer when a stream or connection ends this way
    fn code(cause: io::Cause<&Self::Error>) -> codec::Varint;

    /// the connection is over; `Break` keeps its dialer from reconnecting
    fn closed(
        _: Option<Self>,
        _: &mut Self::Host,
        _: &Hold,
        _: Closed<Self::Error>,
    ) -> ops::ControlFlow<()> {
        ops::ControlFlow::Continue(())
    }
}

/// why a connection ended
#[derive(Debug)]
pub enum Closed<E> {
    App(E),
    /// by [`Conn::close`]
    Local(codec::Varint),
    Peer {
        app: bool,
        code: codec::Varint,
        reason: Vec<u8>,
    },
    /// idle or handshake timeout
    Late,
    /// evicted to make room
    Spare,
    /// stateless reset by the peer (RFC 9000, 10.3)
    Reset,
    /// a transport or handshake error
    Broken(crate::Error),
}

impl<E> From<crate::Error> for Closed<E> {
    fn from(error: crate::Error) -> Self {
        Self::Broken(error)
    }
}

impl<E> From<codec::Code> for Closed<E> {
    fn from(code: codec::Code) -> Self {
        Self::Broken(code.into())
    }
}

/// what each turn of a connection can read and set
#[derive(Debug)]
pub struct Hold {
    /// the stream of this turn
    pub id: stream::Id,
    /// receive window of this stream, `App::DATA[0]` unless the turn sets another
    pub window: u32,
    /// our side
    pub side: stream::Side,
    /// index in [`Dial::targets`](endpoint::Dial), 0 on a server
    pub dial: u32,
    /// total bidirectional streams the peer may have opened so far
    pub bi: u64,
    pub(crate) say: Option<Say>,
}

/// reset and stop codes set during a turn
#[derive(Debug, Default)]
pub(crate) struct Say {
    pub(crate) reset: Option<codec::Varint>,
    pub(crate) stop: Option<codec::Varint>,
}

impl Hold {
    pub(crate) fn new(side: stream::Side, dial: u32) -> Self {
        Self {
            id: codec::Varint::ZERO.into(),
            window: 0,
            side,
            dial,
            bi: 0,
            say: None,
        }
    }

    /// resets our side of the stream
    pub fn reset(&mut self, code: codec::Varint) {
        self.say.get_or_insert_default().reset = Some(code);
    }

    /// asks the peer to stop sending
    pub fn stop(&mut self, code: codec::Varint) {
        self.say.get_or_insert_default().stop = Some(code);
    }
}

/// a connection during its own turn
pub struct Conn<'a, 'd, A: App<'d>, I> {
    pub(crate) out: net::Out<'a, 'd, A::Path, I>,
    pub(crate) side: stream::Side,
    pub(crate) wake: wake::Wake<'d>,
    pub(crate) pass: &'a io::Pass<'d>,
    pub(crate) table: &'a mut stream::Table<[u64]>,
    pub(crate) opens: keep::Opens<'a, 'd, A, stream::Flow>,
    pub(crate) close: Option<codec::Varint>,
    pub(crate) stop: Result<(), net::Stop>,
}

impl<'d, A: App<'d>, I: post::Post<'d>> Conn<'_, 'd, A, I> {
    pub const fn now(&self) -> timer::Tick {
        self.out.now
    }

    /// wakes the connection for another turn
    pub const fn wake(&self) -> wake::Wake<'d> {
        self.wake
    }

    pub const fn side(&self) -> stream::Side {
        self.side
    }

    /// the peer's current path
    pub const fn path(&self) -> &A::Path {
        &self.out.net.road.path
    }

    /// smoothed round-trip time (RFC 9002, 5.3)
    pub fn trip(&self) -> Option<time::Duration> {
        self.out.net.road.pace.trip.time()
    }

    /// when we first sent something since last hearing from the peer
    pub const fn unheard(&self) -> Option<timer::Tick> {
        self.out.net.unheard()
    }

    /// closes the connection after this turn
    pub fn close(&mut self, code: codec::Varint) {
        self.close = Some(code);
    }

    /// opens a stream, its first turn follows this one; `None` at the peer's limit or without a free slot
    pub fn open(&mut self, host: &mut A::Host, dir: stream::Dir) -> Option<stream::Id> {
        use crate::stream::{Come, Go};
        let id = self.table.next(dir, self.opens.blank())?;
        let peer = &self.out.net.limits.peer;
        let (limit, window) = match dir {
            stream::Dir::Bi => (peer.stream[1], Limits::of::<A>(self.side).data[0]),
            stream::Dir::Uni => (peer.stream[2], 0),
        };
        let own = stream::Flow {
            come: Come::new(window),
            go: Go::new(Some(limit)),
        };
        let mut place = self.opens.open(own, host, &self.pass.into())?;
        place.live.call();
        self.table.put(id, place.at);
        Some(id)
    }

    /// schedules a turn for this stream
    pub fn call(&mut self, id: stream::Id) {
        if let Some(at) = self.table.find(id) {
            self.opens.call(at);
        }
    }

    /// largest datagram that fits this path
    pub fn room(&self) -> usize {
        self.out.net.room()
    }

    /// space for a datagram, `Stuck` if it is too large for this path; the bytes written are sent
    pub fn datagram(&mut self, size: usize) -> Result<queue::Space<'_>, io::Step> {
        if size > self.room() {
            return Err(io::Step::Stuck);
        }
        match self.out.datagram(size) {
            Ok(space) => Ok(space),
            Err(stop) => {
                self.stop = Err(stop);
                Err(io::Step::Room)
            }
        }
    }
}

pub(crate) fn params<'d, A: App<'d>>(
    side: stream::Side,
    ids: codec::Ids,
    path: &A::Path,
) -> codec::Params {
    let Limits {
        streams,
        data,
        datagram,
        idle,
    } = Limits::of::<A>(side);
    let idle = if idle == timer::Span::NEVER {
        0
    } else {
        idle.get()
    };
    codec::Params {
        ids,
        idle,
        mtu: u64::from(A::MTU) - path.head().len() as u64,
        data: data[1].into(),
        stream: [data[0].into(); 3],
        count: streams.map(u64::from),
        datagram: datagram.into(),
        ..codec::Params::NONE
    }
}
