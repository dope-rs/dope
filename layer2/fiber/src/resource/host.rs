use crate::{
    ask, notify,
    resource::{self, names},
};
use dope::queue;
use dope_manifold::{conn, desk, io::layer, log, worker};
use dope_sys::ring;
use std::marker;

/// the host of a worker: its gate and its resources
pub struct Host<'d, R: resource::Resource, L> {
    gate: crate::Gate<'d>,
    parts: R::Part<'d>,
    log: marker::PhantomData<L>,
}

impl<'d, R: resource::Resource, L> Host<'d, R, L> {
    pub fn new(gate: crate::Gate<'d>, parts: R::Part<'d>) -> Self {
        Self {
            gate,
            parts,
            log: marker::PhantomData,
        }
    }

    pub fn mount<N, K>(
        &mut self,
        door: R::Door<'d, ()>,
        place: &'d mut R::Place,
        ring: &mut queue::Ring<'d, K>,
    ) -> Result<(R::Kinds, notify::Keeper<Self>), conn::Miss>
    where
        N: worker::Nat,
        K: ring::raw::Kernel,
        R: resource::Mount<'d, N, Self>,
    {
        let kinds = R::mount(door, place, ring, self)?;
        Ok((kinds, notify::Keeper::new(&self.gate)))
    }
}

impl<R: resource::Resource, L: log::Log> worker::Host for Host<'_, R, L> {
    type Log = L;
}

impl<'d, R: resource::Resource, L: log::Log> crate::Gated<'d> for Host<'d, R, L> {
    fn gate(&mut self) -> &mut crate::Gate<'d> {
        &mut self.gate
    }
}

impl<'d, R: resource::Resource, L, I> dope_dns::Hear<'d, I> for Host<'d, R, L>
where
    Self: desk::Lend<'d, dope_dns::Lookup<names::Path>, I>,
{
    type Path = names::Path;
    type Key = u32;

    fn hear(&mut self, at: u32, news: dope_dns::News<'_, 'd>) {
        R::hear(&self.parts, at, &mut self.gate, news);
    }
}

impl<'d, R, L, U, I> desk::Lend<'d, U, I> for Host<'d, R, L>
where
    R: resource::Resource<Part<'d>: resource::Part<I, Out: resource::Gives<'d, ask::Port<'d, U>>>>,
    L: log::Log,
    U: desk::Pool + 'd,
{
    fn desk(&mut self) -> &mut desk::Desk<'d, U> {
        use crate::resource::{Gives as _, Part as _};
        self.parts.part().give().desk(&mut self.gate)
    }
}

impl<'d, R, L, U, T, I> layer::Lend<'d, U, T, I> for Host<'d, R, L>
where
    R: resource::Resource<Part<'d>: resource::Part<I, Out = &'d resource::Far<'d, U, T>>>,
    L: log::Log,
    U: desk::Pool + 'd,
    T: layer::Client,
{
    fn side(&self) -> Option<T::Side> {
        use crate::resource::Part as _;
        self.parts.part().side.clone()
    }
}

impl<'d, R, L, P: 'd, I> ask::Ports<'d, P, I> for Host<'d, R, L>
where
    R: resource::Resource<Part<'d>: resource::Part<I, Out: resource::Gives<'d, P>>>,
{
    fn port(&self) -> &'d P {
        use crate::resource::{Gives as _, Part as _};
        self.parts.part().give()
    }
}
