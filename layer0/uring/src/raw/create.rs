use dope_sys::{
    engine::ring::Backend as _,
    io::socket::option::tuning::Create as _,
    memory::buffer::provided::Context as _,
    probe::{Build as _, Context as _, Validate as _, receive::Validate as _},
    ring::create::{Acquire as _, Build as _, Retain as _},
    table::permit::Create as _,
};

use o3::alloc;

use crate::{
    Admission, Backend, Built, Cause, Created, Engine, Host, Primary, Range, Ready, Recovery,
    Rejection, Removal, Removed, Retained, Ring, Session, Update, Validate, buffers, config,
    engine, host, memory, num, permit, probe, ready, receive, session, sq,
};

impl<C, G, F> engine::raw::Create<C, G, Created<C, F>> for Backend
where
    C: config::Config<G>,
    C::Layout: memory::raw::Canary,
    Host<C>: probe::Build<Update>,
    F: From<alloc::Error> + From<Cause<C>> + From<(Removal<C>, sq::Fixed)>,
    Cause<C>: From<Primary> + From<memory::Error> + From<Admission>,
    Ring<C::Token>: probe::Validate<
            C::Layout,
            Cause<C>,
            Probe = <Host<C> as host::Context>::Probe,
            Cleanup = Recovery<C>,
        > + Validate<
            C::Layout,
            Cause<C>,
            Removal<C>,
            Range = Range,
            Probe = <Host<C> as host::Context>::Probe,
            Update = Update,
            Cleanup = Recovery<C>,
            Release = Removed<C>,
        >,
    Session<C::Token, C::Layout>: session::Create<Cause<C>, Ring = Ring<C::Token>, Cleanup = Retained<C>>
        + receive::Validate<
            Cause<C>,
            Removal<C>,
            Update = Update,
            Cleanup = Recovery<C>,
            Release = Removed<C>,
        >,
{
    type Receive = <Self as permit::Source>::Queue<C::Key, C::Index>;

    unsafe fn try_new(config: &G) -> Result<Built<C, G>, Created<C, F>> {
        use ready::raw::Create as _;
        let config = C::config(config);
        let receive = Self::Receive::try_new(config.files.get() as usize)?;
        let count = num::NonZero::<u32>::MIN.saturating_add(config.files.get() - 1);
        let tuning = C::Tuning::try_new(count)?;
        let (ring, range) = Ring::<C::Token>::acquire(
            config.submit,
            config.complete,
            config.defer,
            config.files,
            config.range,
        )?;
        let recover =
            |result: Recovery<C>| Created::<C, F>::from(result.map_err(Retained::<C>::probe));
        let reject = |error: Rejection<Recovery<C>, Removed<C>>| match error {
            Rejection::Cleanup(result) => recover(result),
            Rejection::Release(Ok(cause)) => Created::<C, F>::Refused(cause.into()),
            Rejection::Release(Err(state)) => Created::<C, F>::Release(state),
        };
        let ring = ring.support().map_err(recover)?;
        let session = <Session<C::Token, C::Layout> as session::Create<Cause<C>>>::try_new(ring)?;
        let session = session::Create::socket(session)?;
        let session = session.receive(Host::<C>::remove).map_err(reject)?;
        let ring = session::Create::finish(session)?;
        let ring = match range {
            Some(range) => Validate::accept(ring, range, Host::<C>::release).map_err(reject)?,
            None => ring,
        };
        let ring = ring.empty(Host::<C>::RING).map_err(recover)?;
        let context = match buffers::raw::Context::new(config.receive) {
            Ok(context) => context,
            Err(error) => return Err(Retained::<C>::open(ring, error).into_result().into()),
        };
        // SAFETY: a successful engine returns this exact context to its owner
        // through quiescence; every registration failure retains it through close.
        let failed = match unsafe { Ready::new(ring, &context) } {
            Ok(ring) => return Ok((Engine::new(ring, tuning), context, receive)),
            Err(ready::Error::Open { ring, error }) => Retained::<C>::open(ring, error),
            Err(ready::Error::Registration { error, producer }) => {
                Retained::<C>::registration(error, producer)
            }
            Err(ready::Error::Provided {
                error,
                ring,
                producer,
            }) => Retained::<C>::provided(error, ring, producer),
        };
        Err(failed.close(context).into())
    }
}
