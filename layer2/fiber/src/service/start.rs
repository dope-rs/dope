use crate::{ask, resource};
use dope::{queue, wake};
use dope_manifold::{keep, log, worker};
use dope_sys::ring;
use o3::proof::region;
use std::marker;

/// one service on a ring of its own
pub(crate) struct Start<'a, R: resource::Resource, L, S, const J: usize> {
    pub(crate) config: R::Config<'a>,
    pub(crate) service: S,
    pub(crate) log: marker::PhantomData<L>,
}

impl<K, R, L, S, const J: usize> queue::Start<K> for Start<'_, R, L, S, J>
where
    K: ring::raw::Kernel,
    R: for<'d> resource::Mount<'d, worker::Zero, resource::Host<'d, R, L>>,
    L: log::Log,
    S: crate::Service<Input = R>,
    for<'d> R::Asks<'d, (), J>:
        keep::Keep<'d, resource::Host<'d, R, L>> + ask::Asks<'d, resource::Host<'d, R, L>>,
{
    type Store = (R::Store, wake::Bell, crate::Lease);
    type Bed<'d>
        = (
        R::Bed<'d>,
        <R as resource::Mount<'d, worker::Zero, resource::Host<'d, R, L>>>::Place,
    )
    where
        Self: 'd;
    type Out = Result<S::Output, resource::Error<R::Error>>;

    fn start<'d>(
        self,
        ring: &mut queue::Ring<'d, K>,
        region: region::Sprout<'d, ()>,
        (store, bell, lease): &'d mut Self::Store,
        (bed, place): &'d mut Self::Bed<'d>,
    ) -> Self::Out
    where
        Self: 'd,
    {
        use crate::{
            Gate,
            resource::{Site, chore::Program},
        };
        use dope::random::Seed;
        use dope_manifold::worker::{Stopped, Worker};
        use dope_runtime::Share;
        let Self {
            config,
            mut service,
            ..
        } = self;
        let gate = Gate::open(lease);
        let seed = Seed::new().map_err(resource::Error::Native)?;
        let site = Site::new::<R>((Share::SINGLE, None), &gate, &seed, region);
        let own = R::open(config, site, store, bed).map_err(resource::Error::Open)?;
        let mut host = resource::Host::<R, L>::new(gate, own.part);
        let kinds = host
            .mount(own.door, place, ring)
            .map_err(resource::Error::Mount)?;
        let mut worker = Worker {
            ring,
            bell,
            kinds,
            host,
        };
        Program::<R::Asks<'d, (), J>>::run(&mut service, own.handle, &mut worker)
            .map_err(|Stopped| resource::Error::Stopped)
    }
}
