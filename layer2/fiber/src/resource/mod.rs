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
pub use remote::Remote;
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

    /// the `Files` of the worker, if there are any
    fn disk(&self) -> Option<file::Files<{ file::JOBS }, { file::PAGE }>> {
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

    fn disk(&self) -> Option<file::Files<{ file::JOBS }, { file::PAGE }>> {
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

impl<R: Remote> Resource for R {
    const POOLS: usize = 1;
    type Config<'a> = &'a R::Config;
    type Error = R::Error;
    type Store = Option<conn::Rooms>;
    type Bed<'d> = mem::MaybeUninit<ask::Port<'d, R::Pool>>;
    type Part<'d> = &'d ask::Port<'d, R::Pool>;
    type Door<'d, I> = Lanes<'d, R::Pool, I>;
    type Asks<'d, I, const J: usize> = [ask::Place<'d, R::Pool, I>; J];

    fn rows(config: &R::Config, workers: num::NonZeroUsize) -> Result<u32, Few> {
        use dope_runtime::Share;
        if let Some(most) = R::most(config)
            && (most.get() as usize) < workers.get()
        {
            return Err(Few { most, workers });
        }
        let first = remote::first::<R>(config, Share::first(workers));
        Ok(remote::all::<R>(first).get())
    }

    fn judge<L: log::Log>(config: &R::Config, faults: &mut Faults) {
        <R as Remote>::judge::<L>(config, faults);
    }

    fn open<'d, P, I>(
        config: &R::Config,
        site: Site<'_, 'd, P>,
        rooms: &'d mut Self::Store,
        bed: &'d mut Self::Bed<'d>,
    ) -> Result<Opened<'d, Self, I>, Self::Error> {
        use dope_dns::Target;
        use dope_manifold::desk::Desk;
        let Address { peer, own } = <R as Remote>::open(config)?;
        let peer = match (peer, &site.names) {
            (Target::Peer(peer), _) => Some(peer),
            (name, Some(names)) => {
                names.follow(site.at, name);
                None
            }
            (Target::Name(name, port), None) => {
                use dope::Parse;
                let peer = Parse::resolve((name.as_str(), port.get()))?;
                Some((&peer).into())
            }
        };
        let first = remote::first::<R>(config, site.share);
        let groups = R::GROUPS.get() as usize;
        let salt = site.salt();
        let (mut pool, dial) = Desk::<R::Pool>::open(site.region, groups, salt, own);
        let mut at = 0;
        while let Some(group) = pool.group(at) {
            group.aim(&mut pool, peer.as_slice(), None);
            if groups > 1 {
                use std::num::NonZeroU32;
                let one = NonZeroU32::MIN;
                group.most(&mut pool, if at == 0 { first } else { one });
            }
            at += 1;
        }
        let port = &*bed.write(ask::Port::new(site.gate, pool));
        Ok(Opened {
            handle: port.handle(site.at).into(),
            part: port,
            door: Lanes {
                dial: dial.at(),
                count: remote::all::<R>(first),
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
        let pool = part.desk(gate);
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
