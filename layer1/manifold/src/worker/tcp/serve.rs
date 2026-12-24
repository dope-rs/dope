use crate::{
    conn, io,
    worker::{self, tcp},
};
use dope::{queue, socket::option, timer, wake};
use o3::proof::region;
use std::{marker, os::fd, rc};

pub(super) const SIZE: usize = 65536;
/// 2^20 files, less 2 for the door and 2 for the worker, plus the row counted in the door
const ROWS: u32 = (1 << 20) - 3;

pub(crate) struct Serve<S, P> {
    /// input bytes that the service waits on, 0 if it does not wait
    waits: usize,
    kind: marker::PhantomData<fn(S, P)>,
}

impl<S, P: io::Pace> io::Pace for Serve<S, P> {
    const LAND: u32 = P::LAND;
    const IDLE: timer::Span = P::IDLE;
    const READ: timer::Span = P::READ;
    const WAIT: timer::Span = P::WAIT;
    const SEND: timer::Span = P::SEND;
    const SHUT: Option<timer::Span> = P::SHUT;
    const UNITS: u32 = P::UNITS;
    const ALIVE: Option<option::Period> = P::ALIVE;
}

impl<'d, S: dope::Service<Io = tcp::Listener<P>> + worker::Host, P: io::Pace> conn::Kind<'d>
    for Serve<S, P>
{
    type Protocol = Self;
    type Intake = conn::Pick<ROWS, 256>;
    type Pace = Self;
    type Door = conn::Listen<'d, (), 1>;
    const BESIDE: bool = false;
}

/// an answer that is longer than the page it goes out in
#[derive(Clone)]
pub(crate) struct Long(rc::Rc<(Vec<u8>, conn::Loan)>);

impl AsRef<[u8]> for Long {
    fn as_ref(&self) -> &[u8] {
        &self.0.0
    }
}

pub(super) struct Start<S, P> {
    pub(super) host: S,
    pub(super) file: fd::OwnedFd,
    pub(super) policy: marker::PhantomData<P>,
}

impl<'d, S: dope::Service<Io = tcp::Listener<P>> + worker::Host, P: io::Pace> io::Protocol<'d>
    for Serve<S, P>
{
    type Host = S;
    type Hold = ();
    type Work = ();
    type Load = Long;
    type Error = tcp::Capacity;
    const RX: usize = SIZE;
    const TX: usize = SIZE;
    const DUPLEX: bool = false;
    const FIRST: bool = false;

    fn open(_: &mut S, _: &mut (), _: io::Origin) -> Self {
        Self {
            waits: 0,
            kind: marker::PhantomData,
        }
    }

    fn turn<'w, O: io::Out<'w, Self::Load>>(
        &mut self,
        io::Turn { host, io, .. }: io::Turn<'_, 'w, 'd, Self, O>,
    ) -> Result<io::Pause, Self::Error> {
        use crate::{
            io::{Step, Tide},
            worker::tcp::{Reply, Sent},
        };
        let bytes = io.input.bytes();
        if bytes.is_empty() {
            let step = if io.seen.ended {
                Step::Close
            } else {
                Step::Rest
            };
            return Ok(step.into());
        }
        // behind an answer that waits more may have come than a message holds
        let count = bytes.len().min(SIZE);
        if count == self.waits {
            return Ok(Step::Read.into());
        }
        if !matches!(io.out.tide(), Tide::Clear) {
            return Ok(Step::Room.into());
        }
        let bytes = &bytes[..count];
        let mut more = Vec::new();
        let mut space = io.out.space();
        let reply = Reply {
            input: bytes,
            space: space.lend().rest(),
            more: &mut more,
        };
        let Sent(sent) = host.serve((bytes, reply))?;
        let (read, wrote) = (sent.input.len(), sent.space.len());
        if read == 0 {
            self.waits = count;
            return Ok(Step::Read.into());
        }
        self.waits = 0;
        if space.cut(wrote).is_err() {
            return Ok(io.out.tide().full().into());
        }
        if !more.is_empty() {
            use crate::io::Text;
            use o3::{data::bytes::Rest, proof::outcome::Dearth};
            let need = more.len();
            let short = Dearth { need, spare: 0 };
            let loan = io.seen.lend(more.capacity() as u32);
            let loan = loan.ok_or(tcp::Capacity::Output(short))?;
            let mut long = Rest::from(Long(rc::Rc::new((more, loan))));
            if io.out.send(Text::Load(&mut long)).is_err() {
                return Err(tcp::Capacity::Output(short));
            }
        }
        io.input.take(read).ok_or(tcp::Capacity::Input)?;
        let step = if io.input.is_empty() {
            Step::Rest
        } else {
            Step::Spent
        };
        Ok(step.into())
    }

    fn end(self, _: &mut S, cause: io::Cause<Self::Error>) {
        if cause == io::Cause::Full {
            use crate::log::Log as _;
            S::Log::warn(format_args!(
                "a connection is closed: its message is longer than {SIZE} bytes"
            ));
        }
    }
}

impl<S: dope::Service<Io = tcp::Listener<P>> + worker::Host, P: io::Pace> queue::Start
    for Start<S, P>
{
    type Store = (conn::Rooms, wake::Bell, conn::Purse);
    type Bed<'d>
        = conn::Bed<'d, Serve<S, P>, worker::Zero>
    where
        Self: 'd;
    type Out = Result<(), tcp::Error>;

    fn start<'d>(
        self,
        ring: &mut queue::Ring<'d>,
        _: region::Sprout<'d, ()>,
        (rooms, bell, purse): &'d mut Self::Store,
        bed: &'d mut Self::Bed<'d>,
    ) -> Self::Out
    where
        Self: 'd,
    {
        use crate::worker::Worker;
        use std::os::fd::AsFd;
        let slot = ring.files(1).ok_or(tcp::Error::Files)?.at(0);
        ring.install(slot, self.file.as_fd())
            .map_err(tcp::Error::Install)?;
        drop(self.file);
        let door = conn::Listen::new([(slot, 1)], (), purse);
        let mut host = self.host;
        let kinds = rooms.mount(bed, ring, door, &mut host)?;
        Worker {
            ring,
            bell,
            kinds,
            host,
        }
        .run();
        Ok(())
    }
}
