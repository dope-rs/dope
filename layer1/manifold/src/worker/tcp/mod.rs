use crate::{conn, io, worker};
use dope::{limit, socket::install};
use dope_sys::{kernel, ring};
use o3::{proof::outcome, store::layout};
use std::{error, fmt, marker, net, num, result};

pub(crate) mod serve;

/// serves TCP on one thread
///
/// ```no_run
/// use dope_manifold::{log, worker::{self, tcp}};
///
/// struct Echo;
///
/// impl worker::Host for Echo {
///     type Log = log::Stderr;
/// }
///
/// impl dope::Service for Echo {
///     type Io = tcp::Listener;
///
///     fn serve<'a>(&'a mut self, (bytes, reply): (&'a [u8], tcp::Reply<'a>)) -> tcp::Result<'a> {
///         reply.send(bytes)
///     }
/// }
///
/// tcp::Listener::bind(([127, 0, 0, 1], 7000).into()).run(Echo)?;
/// # Ok::<_, tcp::Error>(())
/// ```
///
/// counts visits: each line is a name, answered with how often it has come
///
/// ```
/// use dope_manifold::{log, worker::{self, tcp}};
/// use std::{collections::HashMap, num::NonZeroUsize};
///
/// #[derive(Default)]
/// struct Visits(HashMap<Vec<u8>, u64>);
///
/// impl worker::Host for Visits {
///     type Log = log::Stderr;
/// }
///
/// impl dope::Service for Visits {
///     type Io = tcp::Listener;
///
///     fn serve<'a>(&'a mut self, (bytes, reply): (&'a [u8], tcp::Reply<'a>)) -> tcp::Result<'a> {
///         let Some(end) = bytes.iter().position(|&byte| byte == b'\n') else {
///             return reply.wait();
///         };
///         let count = self.0.entry(bytes[..end].to_vec()).or_default();
///         *count += 1;
///         let line = NonZeroUsize::MIN.saturating_add(end);
///         reply.prefix(line, format!("{count}\n").as_bytes())
///     }
/// }
///
/// # use std::{io::{Read, Write}, net::{TcpListener, TcpStream}, thread};
/// # let address = TcpListener::bind("127.0.0.1:0")?.local_addr()?;
/// # thread::spawn(move ||
/// tcp::Listener::bind(address).run(Visits::default())
/// # .expect("it serves"));
/// # let mut peer = loop {
/// #     if let Ok(peer) = TcpStream::connect(address) { break peer }
/// #     thread::yield_now();
/// # };
/// # let mut heard = [0; 6];
/// # peer.write_all(b"ann\nbob\nan")?;
/// # peer.read_exact(&mut heard[..4])?;
/// # peer.write_all(b"n\n")?;
/// # peer.read_exact(&mut heard[4..])?;
/// # assert_eq!(&heard, b"1\n1\n2\n");
/// # Ok::<_, std::io::Error>(())
/// ```
pub struct Listener<P = io::Public> {
    address: net::SocketAddr,
    peers: u32,
    policy: marker::PhantomData<P>,
}

#[derive(Debug)]
pub enum Error {
    Socket(install::Error),
    Peers,
    Table(limit::Refuse),
    Room(kernel::Error),
    Bell(layout::Starved),
    Seed(kernel::Error),
    Ring(ring::Refuse),
    Files,
    Lease,
    Pool(kernel::Error),
    Install(kernel::Error),
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Socket(cause) => write!(f, "cannot listen: {cause}"),
            Self::Peers => f.write_str("no worker holds so many connections, or none at all"),
            Self::Table(cause) => write!(f, "too few file descriptors: {cause}"),
            Self::Room(cause) => write!(f, "no memory for the connections: {cause}"),
            Self::Bell(_) => f.write_str("no memory for a worker"),
            Self::Seed(cause) => write!(f, "the kernel gives no random bytes: {cause}"),
            Self::Ring(cause) => write!(f, "cannot open an io_uring: {cause}"),
            Self::Files => conn::Miss::Files.fmt(f),
            Self::Lease => conn::Miss::Field.fmt(f),
            Self::Pool(cause) => conn::Miss::Pool(*cause).fmt(f),
            Self::Install(cause) => write!(f, "the ring does not take the socket: {cause}"),
        }
    }
}

impl error::Error for Error {}

impl From<conn::Miss> for Error {
    fn from(miss: conn::Miss) -> Self {
        match miss {
            conn::Miss::Rows { .. } => Self::Peers,
            conn::Miss::Files => Self::Files,
            conn::Miss::Field => Self::Lease,
            conn::Miss::Pool(error) => Self::Pool(error),
        }
    }
}

impl<P> dope::Io for Listener<P> {
    type Input<'a> = Read<'a>;
    type Output<'a> = Result<'a>;
}

type Read<'a> = (&'a [u8], Reply<'a>);
pub type Result<'a> = result::Result<Sent<'a>, Capacity>;

#[derive(Debug, Eq, PartialEq)]
pub enum Capacity {
    /// `prefix` counts more bytes than have come
    Input,
    /// the answer is longer than 65536 bytes
    Output(outcome::Dearth<usize, usize>),
}

/// how a service answers: [`send`](Self::send), [`prefix`](Self::prefix) or [`wait`](Self::wait)
pub struct Reply<'a> {
    pub(super) input: &'a [u8],
    pub(super) space: &'a mut [u8],
    /// an answer longer than `space`
    pub(super) more: &'a mut Vec<u8>,
}

pub struct Sent<'a>(pub(super) Reply<'a>);

impl<'a> Reply<'a> {
    /// answers all bytes that have come
    pub fn send(mut self, bytes: &[u8]) -> Result<'a> {
        use crate::worker::tcp::serve::SIZE;
        use std::mem::take;
        let need = bytes.len();
        if need > SIZE {
            let spare = SIZE;
            return Err(Capacity::Output(outcome::Dearth { need, spare }));
        }
        match take(&mut self.space).get_mut(..need) {
            Some(space) => {
                space.copy_from_slice(bytes);
                self.space = space;
            }
            None => self.more.extend_from_slice(bytes),
        }
        Ok(Sent(self))
    }

    /// answers the first `count` bytes, the rest is served next
    pub fn prefix(mut self, count: num::NonZeroUsize, bytes: &[u8]) -> Result<'a> {
        self.input = self.input.get(..count.get()).ok_or(Capacity::Input)?;
        self.send(bytes)
    }

    /// waits for more bytes and is then served again with all of them
    pub fn wait(self) -> Result<'a> {
        Ok(Sent(Reply {
            input: &[],
            space: &mut [],
            ..self
        }))
    }
}

impl<P: io::Pace> Listener<P> {
    /// the socket opens in `run`
    pub const fn bind(address: net::SocketAddr) -> Self {
        Self {
            address,
            peers: P::PEERS,
            policy: marker::PhantomData,
        }
    }

    /// most connections at once
    pub const fn peers(self, peers: u32) -> Self {
        Self { peers, ..self }
    }

    /// returns only if it cannot start
    pub fn run<S: dope::Service<Io = Self> + worker::Host>(
        self,
        host: S,
    ) -> result::Result<(), Error> {
        use crate::{
            conn::Rooms,
            worker::tcp::serve::{Serve, Start},
        };
        use dope::{
            limit::Table,
            queue::Ring,
            random::Seed,
            socket::{Backlog, Door, option::Set},
            wake::Bell,
        };
        use dope_sys::ring::{Depth, Plan};
        use std::num::NonZeroU32;
        let wanted = NonZeroU32::new(self.peers).ok_or(Error::Peers)?;
        let need = Rooms::need::<Serve<S, P>>([1 << 10; 2], 0);
        let purse = limit::Purse::claim(NonZeroU32::MIN, wanted, NonZeroU32::MIN, need);
        let all = purse.house.rows.saturating_sub(1);
        let table = Table::claim(2, all).map_err(Error::Table)?;
        let rows = NonZeroU32::MIN.saturating_add(table.more);
        if rows < wanted {
            use crate::log::Log as _;
            let why = if table.more < all {
                "no more descriptors"
            } else {
                "no more memory"
            };
            S::Log::warn(format_args!("{rows} connections, not {wanted}: {why}"));
        }
        let plan = Plan {
            entries: Depth::fixed::<4096>(),
            returns: Depth::fixed::<{ 1 << 16 }>(),
            files: table.places,
        };
        let door = Door {
            depth: Backlog::of(purse.line),
            options: &Set::serve(P::ALIVE),
        };
        let (file, _) = door.open(self.address).map_err(Error::Socket)?;
        let seed = Seed::new().map_err(Error::Seed)?;
        let mut store = (
            Rooms::new::<Serve<S, P>>(rows).map_err(Error::Room)?,
            Bell::new().map_err(Error::Bell)?,
            conn::Purse::new(purse, &seed),
        );
        let start = Start {
            host,
            file,
            policy: marker::PhantomData::<P>,
        };
        Ring::mount(&plan, &mut store, start).map_err(Error::Ring)?
    }
}
