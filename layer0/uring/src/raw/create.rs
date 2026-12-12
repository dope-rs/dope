use std::{mem, ptr};

use dope_sys::{
    io::socket::option::tuning::Create as _, memory::buffer::provided::Context as _,
    probe::Context as _, ring::create, table::permit::Create as _,
};

use o3::{alloc, mem::slot};

use crate::{
    Backend, Built, Cause, Created, Host, Primary, Release, Removal, Retained, Ring,
    Session, buffers, config, engine, memory, num, permit, probe,
    reactor::{ring, ring::wait::Range},
    ready, sq,
};

impl Backend {
    /// # Safety
    /// Retain the returned buffer context alongside the backend until native
    /// quiescence and destruction, including every returned partial cleanup owner.
    pub unsafe fn try_new<'p, C, G, F>(
        config: &G,
        recovery: &'p mut engine::raw::Recovery<Retained<C>, Release<C>>,
    ) -> Result<Built<C, G>, Created<'p, C, F>>
    where
        C: config::Config<G>,
        C::Layout: memory::raw::Canary,
        Host<C>: probe::Context,
        F: From<alloc::Error> + From<Cause<C>> + From<(Removal<C>, sq::Fixed)>,
    {
        let config = C::config(config);
        let receive =
            <Self as permit::Source>::Queue::<C::Generation, C::Index>::try_new(
                config.receivers as usize,
            )?;
        let count = num::NonZero::<u32>::MIN.saturating_add(config.files.get() - 1);
        let tuning = C::Tuning::try_new(count)?;
        let mut ring: Ring<C::Token> =
            match ring::ffi::Map::open(config.submit, config.complete, config.defer) {
                Ok(ring) => ring,
                Err(create::Error::Refused(cause)) => {
                    return Err(engine::Rejected::Refused(
                        Cause::<C>::from(Primary::Ring(cause)).into(),
                    ));
                }
                Err(create::Error::Cleanup(state)) => {
                    return Err(recovery.cleanup(Retained::<C>::from(state)));
                }
            };
        let admitted = ring
            .prepare(config.files, config.range)
            .map_err(Cause::<C>::from)
            .and_then(|()| ring.inspect().map_err(Cause::<C>::from));
        if let Err(primary) = admitted {
            return Err(Retained::<C>::close_ring(ring, primary, recovery.cleanup_slot()).into());
        }
        let range = config.range.map(Range::new);
        let place = ptr::from_mut(recovery);
        // SAFETY: only a failed stage can return a loan of the recovery slot.
        // Its error returns from construction before the next exclusive loan.
        let mut ring = unsafe {
            let session = Session::try_new::<Cause<C>, F>(ring, &mut *place)?;
            let session = session.socket::<Cause<C>, F>(&mut *place)?;
            let session = session.receive::<Cause<C>, F>(&mut *place)?;
            let ring = session.finish::<Cause<C>, F>(&mut *place)?;
            match range {
                Some(range) => ring.accept::<C::Layout, Cause<C>, F>(range, &mut *place)?,
                None => ring,
            }
        };
        // SAFETY: every stage completed and returned only owned state.
        let recovery = unsafe { &mut *place };
        if let Err(cause) = ring.empty(Host::<C>::RING) {
            return Err(
                Retained::<C>::close_ring(ring, cause.into(), recovery.cleanup_slot()).into(),
            );
        }
        let context = match buffers::raw::Context::new(config.receive) {
            Ok(context) => context,
            Err(error) => {
                return Err(Retained::<C>::open(ring, error)
                    .into_result(recovery.cleanup_slot())
                    .into());
            }
        };
        // SAFETY: a successful engine returns this exact context to its owner
        // through quiescence; every registration failure retains it through close.
        let mut failed = mem::MaybeUninit::uninit();
        let failed = slot::Vacant::new(&mut failed);
        let failed = match unsafe { buffers::raw::Producer::ready(ring, &context, failed) } {
            Ok(ring) => return Ok((ring, tuning, context, receive)),
            Err(failed) => match failed.take().0 {
                ready::Error::Open { ring, error } => Retained::<C>::open(ring, error),
                ready::Error::Registration { error, producer } => {
                    Retained::<C>::registration(error, producer)
                }
                ready::Error::Provided {
                    error,
                    ring,
                    producer,
                } => Retained::<C>::provided(error, ring, producer),
            },
        };
        Err(failed.close(context, recovery.cleanup_slot()).into())
    }
}
