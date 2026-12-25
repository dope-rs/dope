//! what waits for others: sockets, another program's output, a tun

use crate::{file::pipe, notify, resource};
use dope::queue;
use dope_manifold::{
    conn,
    desk::{self, disk},
    worker,
};
use dope_sys::{kernel, ring, socket};
use std::{cell, num, os::fd, rc};

mod fault;
mod packets;
mod peer;
mod recv;

pub use fault::Fault;
pub use packets::Packets;
pub use peer::Peer;
pub use recv::Recv;

/// how many places are free, and who waits for one
struct Home {
    free: cell::Cell<usize>,
    news: notify::Notify,
}

/// one place; dropped, it is for the next one
struct Place(rc::Rc<Home>);

impl Drop for Place {
    fn drop(&mut self) {
        self.0.free.set(self.0.free.get() + 1);
        self.0.news.notify_one();
    }
}

/// a descriptor in its place
struct Link {
    own: rc::Rc<dope::file::File>,
    _place: Place,
}

impl Link {
    /// from here on the ring waits for it, and no call of the worker does
    fn new(place: Place, own: fd::OwnedFd) -> Self {
        use dope::native::Engine;
        use dope_sys::ring::raw::Kernel as _;
        use std::os::fd::AsFd as _;
        Engine::unblock(own.as_fd());
        Self {
            own: rc::Rc::new(own.into()),
            _place: place,
        }
    }
}

/// one half of a connection; dropped, the other side hears it
pub(super) struct Half {
    link: rc::Rc<Link>,
    how: socket::How,
}

impl Drop for Half {
    fn drop(&mut self) {
        use std::os::fd::AsFd as _;
        // the peer may have closed before us
        let _ = self.how.shutdown(self.link.own.as_fd());
    }
}

/// the peer has taken the connection
struct Met;

impl crate::file::Given for Met {
    const KEPT: bool = false;

    fn take(reply: disk::Reply) -> Result<Self, desk::Miss> {
        <()>::take(reply).map(|()| Self)
    }
}

/// descriptors that wait for others, `N` at once
///
/// ```
/// use dope_fiber::file::{pipe::{Cut, Pipe}, wires::{Fault, Wires}};
/// use std::time::Duration;
///
/// #[dope_fiber::fiber]
/// async fn ask(wires: Wires<4>) -> Result<Result<Option<Vec<u8>>, Cut>, Fault> {
///     let Pipe { mut come, mut out } = wires
///         .dial("/run/redis.sock")
///         .timeout(Duration::from_secs(1))
///         .await?;
///     Ok(match out.send(b"PING\r\n").await {
///         Ok(()) => come.read().into_owned().await,
///         Err(cut) => Err(cut),
///     })
/// }
/// ```
#[derive(Clone)]
pub struct Wires<const N: usize> {
    disk: crate::file::Disk,
    home: rc::Rc<Home>,
}

impl<const N: usize> Wires<N> {
    #[dope_gen::fiber(crate = crate)]
    async fn place(&self) -> Place {
        while self.home.free.get() == 0 {
            self.home.news.notified().await;
        }
        self.home.free.update(|free| free - 1);
        Place(self.home.clone())
    }

    /// waits for a place, then for who listens, until a `timeout`; some kernels send guests away when his line is full
    #[dope_gen::fiber(crate = crate)]
    pub async fn dial<'p>(&self, to: impl Into<Peer<'p>>) -> Result<pipe::Pipe, Fault> {
        use crate::file::Goes;
        use dope_manifold::desk::disk::Work;
        let peer = to.into().read()?;
        let place = self.place().await;
        let own = peer.socket().map_err(crate::file::Fault::from)?;
        let link = rc::Rc::new(Link::new(place, own));
        let file = link.own.clone();
        let Met = self.disk.act(Work::Dial { file, peer }).await?;
        let [come, out] = [socket::How::Read, socket::How::Write].map(|how| Half {
            link: link.clone(),
            how,
        });
        let goes = Goes::new(self.disk, link.own.clone(), None);
        Ok(pipe::Pipe {
            come: (crate::file::Comes::new(self.disk, link.own.clone()), come).into(),
            out: (goes, out).into(),
        })
    }

    /// what another program says into the pipe that was given to it; a kernel without a ring makes that nonblocking
    #[dope_gen::fiber(crate = crate)]
    pub async fn come(&self, own: impl Into<fd::OwnedFd>) -> pipe::Come {
        let link = rc::Rc::new(Link::new(self.place().await, own.into()));
        let comes = crate::file::Comes::new(self.disk, link.own.clone());
        let how = socket::How::Read;
        (comes, Half { link, how }).into()
    }

    /// the packets of a tun; a kernel without a ring makes that nonblocking
    #[dope_gen::fiber(crate = crate)]
    pub async fn tun(&self, own: impl Into<fd::OwnedFd>) -> Packets {
        Packets::new(self.disk, Link::new(self.place().await, own.into()))
    }
}

impl<const N: usize> resource::Resource for Wires<N> {
    type Config<'a> = ();
    type Error = kernel::Error;
    type Store = <crate::file::Disk as resource::Resource>::Store;
    type Bed<'d> = <crate::file::Disk as resource::Resource>::Bed<'d>;
    type Part<'d> = <crate::file::Disk as resource::Resource>::Part<'d>;
    type Door<'d, I> = <crate::file::Disk as resource::Resource>::Door<'d, I>;
    /// each wire asks for itself, whatever the program allows its other resources
    type Asks<'d, I, const J: usize> =
        <crate::file::Disk as resource::Resource>::Asks<'d, I, { crate::file::Pool::JOBS }>;

    fn rows((): (), workers: num::NonZeroUsize) -> Result<u32, resource::Few> {
        crate::file::Disk::rows((), workers)
    }

    fn open<'d, P, I>(
        (): (),
        site: resource::Site<'_, 'd, P>,
        store: &'d mut Self::Store,
        bed: &'d mut Self::Bed<'d>,
    ) -> Result<resource::Opened<'d, Self, I>, Self::Error> {
        const {
            assert!(
                2 * N <= crate::file::Pool::JOBS,
                "a wire reads and writes at once, and 32 things are done at a time"
            );
        }
        let resource::Opened { handle, part, door } =
            <crate::file::Disk as resource::Resource>::open::<P, I>((), site, store, bed)?;
        let home = Home {
            free: cell::Cell::new(N),
            news: notify::Notify::new(),
        };
        let handle = Self {
            disk: handle,
            home: rc::Rc::new(home),
        };
        Ok(resource::Opened { handle, part, door })
    }
}

impl<'d, const C: usize, N, H, I> resource::Mount<'d, N, H, I> for Wires<C>
where
    N: worker::Nat,
    crate::file::Disk: resource::Mount<'d, N, H, I>,
{
    type Place = <crate::file::Disk as resource::Mount<'d, N, H, I>>::Place;
    type Kinds = <crate::file::Disk as resource::Mount<'d, N, H, I>>::Kinds;

    fn mount<K: ring::raw::Kernel>(
        door: Self::Door<'d, I>,
        place: &'d mut Self::Place,
        ring: &mut queue::Ring<'d, K>,
        host: &mut H,
    ) -> Result<Self::Kinds, conn::Miss> {
        <crate::file::Disk as resource::Mount<'d, N, H, I>>::mount(door, place, ring, host)
    }
}
