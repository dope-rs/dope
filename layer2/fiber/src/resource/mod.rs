use crate::{ask, file, several};
use dope_manifold::{conn, log};
use o3::proof;
use std::{convert, mem, num};

mod address;
pub mod chore;
mod error;
mod faults;
mod few;
mod host;
mod lanes;
mod mount;
pub mod names;
mod next;
mod opened;
mod part;
mod remote;
pub mod signal;
mod site;
pub mod store;

pub use address::Address;
pub use error::Error;
pub use faults::Faults;
pub use few::Few;
pub use host::Host;
pub use lanes::Lanes;
pub use mount::Mount;
pub use next::Next;
pub use opened::Opened;
pub use part::Part;
pub use remote::{Remote, far::Far, gives::Gives, over::Over, reach::Reach};
pub use site::Site;

/// something that a worker opens once and lends to its fibers
pub trait Resource: 'static + Sized {
    const POOLS: usize = 0;
    const NAMES: bool = false;
    type Config<'a>: Copy;
    type Error;
    type Store: Default;
    type Bed<'d>: proof::Primal;
    type Part<'d>: Copy;
    type Door<'d, I>;
    type Asks<'d, I, const J: usize>: ask::Places;

    fn rows(config: Self::Config<'_>, workers: num::NonZeroUsize) -> Result<u32, Few>;

    fn judge<L: log::Log>(_: Self::Config<'_>, _: &mut Faults) {}

    fn open<'d, P, I>(
        config: Self::Config<'_>,
        site: Site<'_, 'd, P>,
        store: &'d mut Self::Store,
        bed: &'d mut Self::Bed<'d>,
    ) -> Result<Opened<'d, Self, I>, Self::Error>;

    fn hear<'d>(_: &Self::Part<'d>, _: u32, _: &mut crate::Gate<'d>, _: dope_dns::News<'_, 'd>) {}

    /// who reads the files of the worker, if there is anybody
    fn disk(&self) -> Option<file::Disk> {
        None
    }
}

impl Resource for () {
    type Config<'a> = ();
    type Error = convert::Infallible;
    type Store = ();
    type Bed<'d> = ();
    type Part<'d> = ();
    type Door<'d, I> = ();
    type Asks<'d, I, const J: usize> = ();

    fn rows((): (), _: num::NonZeroUsize) -> Result<u32, Few> {
        Ok(0)
    }

    fn open<'d, P, I>(
        (): (),
        _: Site<'_, 'd, P>,
        (): &'d mut (),
        (): &'d mut (),
    ) -> Result<Opened<'d, Self, I>, Self::Error> {
        Ok(Opened {
            handle: (),
            part: (),
            door: (),
        })
    }
}

type One<'d, R> = <R as Resource>::Asks<'d, (), 1>;

impl<A: Resource, B: Resource> Resource for (A, B) {
    const POOLS: usize = A::POOLS + B::POOLS;
    const NAMES: bool = A::NAMES || B::NAMES;
    type Config<'a> = (A::Config<'a>, B::Config<'a>);
    type Error = several::Either<A::Error, B::Error>;
    type Store = (A::Store, B::Store);
    type Bed<'d> = (A::Bed<'d>, B::Bed<'d>);
    type Part<'d> = (A::Part<'d>, B::Part<'d>);
    type Door<'d, I> = (A::Door<'d, I>, B::Door<'d, Next<I>>);
    type Asks<'d, I, const J: usize> = (A::Asks<'d, I, J>, B::Asks<'d, Next<I>, J>);

    fn rows((one, two): Self::Config<'_>, workers: num::NonZeroUsize) -> Result<u32, Few> {
        Ok(A::rows(one, workers)?.saturating_add(B::rows(two, workers)?))
    }

    fn disk(&self) -> Option<file::Disk> {
        self.0.disk().or_else(|| self.1.disk())
    }

    fn judge<L: log::Log>((one, two): Self::Config<'_>, faults: &mut Faults) {
        A::judge::<L>(one, faults);
        B::judge::<L>(two, faults);
    }

    fn hear<'d>(
        part: &Self::Part<'d>,
        at: u32,
        gate: &mut crate::Gate<'d>,
        news: dope_dns::News<'_, 'd>,
    ) {
        match at.checked_sub(<One<'d, A> as ask::Places>::COUNT) {
            None => A::hear(&part.0, at, gate, news),
            Some(at) => B::hear(&part.1, at, gate, news),
        }
    }

    fn open<'d, P, I>(
        (one, two): Self::Config<'_>,
        site: Site<'_, 'd, P>,
        store: &'d mut Self::Store,
        bed: &'d mut Self::Bed<'d>,
    ) -> Result<Opened<'d, Self, I>, Self::Error> {
        let (left, right) = site.split(<One<'d, A> as ask::Places>::COUNT);
        let one = A::open(one, left, &mut store.0, &mut bed.0).map_err(several::Either::Left)?;
        let two = B::open(two, right, &mut store.1, &mut bed.1).map_err(several::Either::Right)?;
        Ok(Opened {
            handle: (one.handle, two.handle),
            part: (one.part, two.part),
            door: (one.door, two.door),
        })
    }
}

/// the questions of a pool
type Desk<X> = <<X as Reach>::Pool as Remote>::Pool;
/// what a worker has of its server
type Own<'d, X> = Far<'d, Desk<X>, <X as Reach>::Tls>;

impl<X: Reach> Resource for X {
    const POOLS: usize = 1;
    type Config<'a> = &'a <X::Pool as Remote>::Config;
    type Error = <X::Pool as Remote>::Error;
    type Store = Option<conn::Rooms>;
    type Bed<'d> = mem::MaybeUninit<Own<'d, X>>;
    type Part<'d> = &'d Own<'d, X>;
    type Door<'d, I> = Lanes<'d, Desk<X>, I>;
    type Asks<'d, I, const J: usize> = [ask::Place<'d, Desk<X>, I>; J];

    fn rows(config: Self::Config<'_>, workers: num::NonZeroUsize) -> Result<u32, Few> {
        use dope_runtime::Share;
        if let Some(most) = X::Pool::most(config)
            && (most.get() as usize) < workers.get()
        {
            return Err(Few { most, workers });
        }
        let first = remote::first::<X::Pool>(config, Share::first(workers));
        Ok(remote::all::<X::Pool>(first).get())
    }

    fn judge<L: log::Log>(config: Self::Config<'_>, faults: &mut Faults) {
        <X::Pool as Remote>::judge::<X::Tls, L>(config, faults);
    }

    fn open<'d, P, I>(
        config: Self::Config<'_>,
        site: Site<'_, 'd, P>,
        rooms: &'d mut Self::Store,
        bed: &'d mut Self::Bed<'d>,
    ) -> Result<Opened<'d, Self, I>, Self::Error> {
        use crate::ask::Port;
        use dope_dns::Target;
        use dope_manifold::desk;
        let Address { peer, tls, own } = <X::Pool as Remote>::open::<X::Tls>(config)?;
        let peers = match (peer, &site.names) {
            (Target::Peer(peer), _) => vec![peer],
            (name, Some(names)) => {
                names.follow(site.at, name);
                Vec::new()
            }
            (Target::Name(name, port), None) => {
                use dope::Parse;
                use std::net::ToSocketAddrs as _;
                let found = (name.as_str(), port.get()).to_socket_addrs();
                let found = found.map_err(Parse::Resolve)?;
                // each of them: a server may listen at the last alone
                let peers: Vec<_> = found.map(|peer| (&peer).into()).collect();
                if peers.is_empty() {
                    return Err(Parse::Empty.into());
                }
                peers
            }
        };
        let first = remote::first::<X::Pool>(config, site.share);
        let groups = X::Pool::GROUPS.get() as usize;
        let salt = site.salt();
        let (mut pool, dial) = desk::Desk::open(site.region, groups, salt, own);
        let mut at = 0;
        while let Some(group) = pool.group(at) {
            group.aim(&mut pool, &peers, None);
            if groups > 1 {
                use std::num::NonZeroU32;
                let one = NonZeroU32::MIN;
                group.most(&mut pool, if at == 0 { first } else { one });
            }
            at += 1;
        }
        let far = &*bed.write(Far {
            port: Port::new(site.gate, pool),
            side: tls,
        });
        Ok(Opened {
            handle: X::new(far.port.handle(site.at).into()),
            part: far,
            door: Lanes {
                dial: dial.at(),
                count: remote::all::<X::Pool>(first),
                rooms,
            },
        })
    }

    fn hear<'d>(
        part: &Self::Part<'d>,
        _: u32,
        gate: &mut crate::Gate<'d>,
        news: dope_dns::News<'_, 'd>,
    ) {
        let pool = part.port.desk(gate);
        let mut at = 0;
        while let Some(group) = pool.group(at) {
            match news {
                dope_dns::News::Found { peers, hint, .. } => {
                    group.aim(pool, peers, hint);
                }
                dope_dns::News::Gone(fault) => {
                    group.void(pool, fault.into());
                }
                dope_dns::News::Stale(_) => {}
            }
            at += 1;
        }
    }
}
