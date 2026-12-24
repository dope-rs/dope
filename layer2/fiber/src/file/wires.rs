//! connections to sockets of this host

use crate::{
    ask::{self, part},
    file::{self, pipe},
    notify, resource, time,
};
use dope::queue;
use dope_manifold::{conn, worker};
use dope_sys::{
    kernel, ring,
    socket::{self, addr},
};
use std::{cell, error, fmt, io, num, path, pin, rc, task};

const JOBS: usize = 32;
const PAGE: usize = 16 << 10;

type Net = file::Files<JOBS, PAGE>;
type Jobs = file::Jobs<JOBS, PAGE>;
pub(super) type Read = ask::Asked<ask::Ask<Jobs, file::Bytes, ask::Any>>;
type Write = part::Values<ask::Asked<ask::Ask<Jobs, file::Whole, ask::Any>>>;

/// why nobody answers behind a path
#[derive(Debug)]
pub enum Fault {
    /// the path is empty, or too long for a socket
    Path(addr::Path),
    /// nobody listens there, or his line is full
    Dial(io::Error),
    Late,
}

impl From<time::Elapsed> for Fault {
    fn from(_: time::Elapsed) -> Self {
        Self::Late
    }
}

impl fmt::Display for Fault {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Path(_) => f.write_str("the path fits no socket"),
            Self::Dial(cause) => cause.fmt(f),
            Self::Late => f.write_str("nobody has answered in time"),
        }
    }
}

impl error::Error for Fault {
    fn source(&self) -> Option<&(dyn error::Error + 'static)> {
        match self {
            Self::Dial(cause) => Some(cause),
            Self::Path(_) | Self::Late => None,
        }
    }
}

struct Home {
    net: Net,
    free: cell::Cell<usize>,
    news: notify::Notify,
}

/// connections to local sockets, at most `N` at once
///
/// ```
/// use dope_fiber::file::{pipe::Cut, wires::{Fault, Wires}};
/// use std::path::Path;
///
/// #[dope_fiber::fiber]
/// async fn ask(wires: Wires<4>, path: &Path) -> Result<Result<Option<Vec<u8>>, Cut>, Fault> {
///     let mut pipe = wires.dial(path).await?;
///     Ok(match pipe.out.send(b"PING\r\n").await {
///         Ok(()) => pipe.come.read().await,
///         Err(cut) => Err(cut),
///     })
/// }
/// ```
#[derive(Clone)]
pub struct Wires<const N: usize>(rc::Rc<Home>);

impl<const N: usize> Wires<N> {
    /// waits for a place, not for whoever listens there
    pub fn dial<'a>(&'a self, path: &'a path::Path) -> Dial<'a> {
        Dial {
            home: &self.0,
            path,
            wait: None,
        }
    }
}

/// a connection that waits for its place
#[must_use = "an operation does nothing unless it is awaited"]
pub struct Dial<'a> {
    home: &'a rc::Rc<Home>,
    path: &'a path::Path,
    wait: Option<notify::Notified<'a>>,
}

impl crate::Op for Dial<'_> {
    type Output = Result<pipe::Pipe, Fault>;

    fn poll(self: pin::Pin<&mut Self>, turn: &mut crate::Turn<'_>) -> task::Poll<Self::Output> {
        use dope::socket::Unix;
        let Self { home, path, wait } = self.get_mut();
        while home.free.get() == 0 {
            let news = wait.get_or_insert_with(|| home.news.notified());
            task::ready!(crate::Op::poll(pin::Pin::new(news), turn));
            *wait = None;
        }
        let peer = Unix::try_from(*path).map_err(Fault::Path)?;
        let file = peer.dial().map_err(Fault::Dial)?;
        home.free.set(home.free.get() - 1);
        let link = Link {
            home: (*home).clone(),
            file: file.into(),
        };
        task::Poll::Ready(Ok(link.into()))
    }
}

/// a connection in the ring
pub(super) struct Link {
    home: rc::Rc<Home>,
    file: file::Device,
}

/// a message on its way to a socket, part by part
pub(super) struct Go {
    bytes: rc::Rc<Vec<u8>>,
    sent: usize,
    write: Option<Write>,
}

impl Go {
    pub(super) fn new(bytes: Vec<u8>) -> Self {
        Self {
            bytes: rc::Rc::new(bytes),
            sent: 0,
            write: None,
        }
    }

    /// until the socket has all of it
    pub(super) fn poll(
        &mut self,
        link: &Link,
        turn: &mut crate::Turn<'_>,
    ) -> task::Poll<Result<(), file::Fault>> {
        use crate::Op as _;
        loop {
            if let Some(write) = &mut self.write {
                let done = task::ready!(pin::Pin::new(write).poll(turn));
                self.write = None;
                done?;
            }
            let end = self.bytes.len().min(self.sent + PAGE);
            if self.sent == end {
                return task::Poll::Ready(Ok(()));
            }
            let whole = file::Whole {
                bytes: self.bytes.clone(),
                part: self.sent..end,
            };
            self.sent = end;
            self.write = Some(link.home.net.part(&link.file, whole));
        }
    }
}

impl Link {
    pub(super) fn read(&self) -> Read {
        self.home.net.next(&self.file, PAGE as u32)
    }

    /// nothing is read any more; a read that waits in the ring ends by it
    pub(super) fn quit(&self) {
        self.shut(socket::How::Read);
    }

    pub(super) fn finish(&self) {
        self.shut(socket::How::Write);
    }

    fn shut(&self, how: socket::How) {
        use std::os::fd::AsFd as _;
        // the peer may have closed before us
        let _ = how.shutdown(self.file.as_fd());
    }
}

impl Drop for Link {
    fn drop(&mut self) {
        self.home.free.set(self.home.free.get() + 1);
        self.home.news.notify_one();
    }
}

impl<const N: usize> resource::Resource for Wires<N> {
    const POOLS: usize = Net::POOLS;
    type Config<'a> = ();
    type Error = kernel::Error;
    type Store = <Net as resource::Resource>::Store;
    type Bed<'d> = <Net as resource::Resource>::Bed<'d>;
    type Part<'d> = <Net as resource::Resource>::Part<'d>;
    type Door<'d, I> = <Net as resource::Resource>::Door<'d, I>;
    /// each wire asks for itself, whatever the program allows its other resources
    type Asks<'d, I, const J: usize> = <Net as resource::Resource>::Asks<'d, I, JOBS>;

    fn rows((): (), workers: num::NonZeroUsize) -> Result<u32, resource::Few> {
        Net::rows((), workers)
    }

    fn open<'d, P, I>(
        (): (),
        site: resource::Site<'_, 'd, P>,
        store: &'d mut Self::Store,
        bed: &'d mut Self::Bed<'d>,
    ) -> Result<resource::Opened<'d, Self, I>, Self::Error> {
        const {
            assert!(
                2 * N <= JOBS,
                "a wire reads and writes at once, and 32 jobs are all there are"
            );
        }
        let resource::Opened { handle, part, door } =
            <Net as resource::Resource>::open::<P, I>((), site, store, bed)?;
        let home = Home {
            net: handle,
            free: cell::Cell::new(N),
            news: notify::Notify::new(),
        };
        Ok(resource::Opened {
            handle: Self(rc::Rc::new(home)),
            part,
            door,
        })
    }
}

impl<'d, const C: usize, N, H, I> resource::Mount<'d, N, H, I> for Wires<C>
where
    N: worker::Nat,
    Net: resource::Mount<'d, N, H, I>,
{
    type Place = <Net as resource::Mount<'d, N, H, I>>::Place;
    type Kinds = <Net as resource::Mount<'d, N, H, I>>::Kinds;

    fn mount<K: ring::raw::Kernel>(
        door: Self::Door<'d, I>,
        place: &'d mut Self::Place,
        ring: &mut queue::Ring<'d, K>,
        host: &mut H,
    ) -> Result<Self::Kinds, conn::Miss> {
        Net::mount(door, place, ring, host)
    }
}
