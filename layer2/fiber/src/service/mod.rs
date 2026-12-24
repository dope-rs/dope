use crate::{ask, resource};
use dope_manifold::{keep, log, worker};
use dope_sys::ring;

pub(crate) mod start;

/// a program of one worker, run with its resources
pub trait Service {
    type Input;
    type Output;

    fn serve(
        &mut self,
        input: Self::Input,
        fiber: &mut crate::Frame,
    ) -> impl Future<Output = Self::Output>;

    /// runs it on this thread: `K` engine of the ring, `L` log (`()`: none), `J` most requests to one resource at once
    ///
    /// ```no_run
    /// use dope::native::Engine;
    /// use dope_fiber::{Exit, Service as _, resource::signal::Stop, several::Either, time::sleep};
    /// use dope_manifold::log::Stderr;
    /// use std::{fs, io, time::Duration};
    ///
    /// struct Load;
    ///
    /// #[dope_fiber::service]
    /// impl Load {
    ///     async fn serve(&mut self, stop: Stop) -> io::Result<()> {
    ///         while let Either::Left(()) = sleep(Duration::from_secs(60)).select(stop.told()).await {
    ///             print!("load {}", fs::read_to_string("/proc/loadavg")?);
    ///         }
    ///         Ok(())
    ///     }
    /// }
    ///
    /// fn main() -> Result<(), Exit> {
    ///     Ok(Load.run::<Engine, Stderr, 1>(())??)
    /// }
    /// ```
    fn run<K, L, const J: usize>(
        self,
        config: <Self::Input as resource::Resource>::Config<'_>,
    ) -> Result<Self::Output, resource::Error<<Self::Input as resource::Resource>::Error>>
    where
        Self: Sized,
        Self::Input: for<'d> resource::Mount<'d, worker::Zero, resource::Host<'d, Self::Input, L>>,
        for<'d> <Self::Input as resource::Resource>::Asks<'d, (), J>: keep::Keep<'d, resource::Host<'d, Self::Input, L>>
            + ask::Asks<'d, resource::Host<'d, Self::Input, L>>,
        K: ring::raw::Kernel,
        L: log::Log,
    {
        use crate::{
            Lease,
            resource::{Faults, Resource as _},
            service::start::Start,
        };
        use dope::{queue::Ring, wake::Bell};
        use dope_manifold::conn::Miss;
        use dope_sys::ring::{Depth, Plan};
        use std::{
            marker::PhantomData,
            num::{NonZeroU32, NonZeroUsize},
        };
        Faults::of::<Self::Input, L>(config).map_err(resource::Error::Judged)?;
        let rows = Self::Input::rows(config, NonZeroUsize::MIN).map_err(resource::Error::Few)?;
        let plan = Plan {
            entries: Depth::fixed::<256>(),
            returns: Depth::fixed::<1024>(),
            files: NonZeroU32::MIN
                .checked_add(rows)
                .ok_or(resource::Error::Mount(Miss::Files))?,
        };
        let mut store = (
            <Self::Input as resource::Resource>::Store::default(),
            Bell::new().map_err(resource::Error::Memory)?,
            Lease::take().ok_or(resource::Error::Lease)?,
        );
        let start = Start::<Self::Input, L, Self, J> {
            config,
            service: self,
            log: PhantomData,
        };
        Ring::<K>::mount(&plan, &mut store, start).map_err(resource::Error::Ring)?
    }
}
