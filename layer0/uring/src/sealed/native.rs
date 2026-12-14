use dope_sys::{
    engine::{self, Rejected, admit::Boot, ring::config::Build},
    io::{Close, reactor::complete},
    memory::Receive,
    probe::Probe,
    ring::create,
};
use o3::{base::num::bounded, buffer::storage::provided::native, mem::slot::Vacant};

use crate::{
    Backend, Primary, Refused, Removed, Ring, SetupError,
    reactor::{
        buffers::{self, probe::Canary},
        mappings::Region,
        register::{
            Sentinel,
            owned::{self, Closing},
        },
        ring::{
            self, Ready, Session,
            teardown::Resources,
            wait::{Range, Released},
        },
    },
};

type Opened<'p, T, Q> = Result<
    Boot<(Ready<T>, native::raw::Mapped<Receive>, Vacant<'p, Q>)>,
    SetupError<'p, T, Refused<T>>,
>;
type Kept<T> = Resources<T, Refused<T>>;
type Freed<T> = Released<T, Removed>;
type Stopped<T> = Closing<Region, <Ready<T> as Close>::State>;

impl engine::Native for Backend {
    const SYNC_CLOSE: bool = false;

    type Ring<T: complete::Token> = Ready<T>;
    type Poll = crate::PollError;
    type Update = crate::Update;
    type Pool = native::raw::Mapped<Receive>;
    type Refuse<T: complete::Token> = Refused<T>;
    type Removed = Removed;
    type Kept<T: complete::Token> = Kept<T>;
    type Freed<T: complete::Token> = Freed<T>;
    type Stopped<T: complete::Token> = Stopped<T>;

    fn try_new<'p, T, Q>(
        config: Build,
        recovery: &'p mut engine::Recovery<Kept<T>, Freed<T>, Q>,
    ) -> Opened<'p, T, Q>
    where
        T: complete::Token,
    {
        const {
            let word = size_of::<usize>();
            assert!(size_of::<buffers::Context>() == 2 * word + size_of::<Receive>());
            assert!(size_of::<buffers::Producer>() == 5 * word);
            assert!(
                size_of::<Canary>()
                    == size_of::<buffers::Context>() + size_of::<buffers::Producer>()
            );
        }
        let Some(files) =
            bounded::raw::U32::<1, { Backend::FIXED_FILES }>::new(config.files.get() + 1)
        else {
            return Err(Rejected::Refused(
                Primary::Register(Sentinel::Capacity(config.files)).into(),
            ));
        };
        let mut ring: Ring<T> =
            match ring::ffi::Map::open(config.submit, config.complete, config.defer) {
                Ok(ring) => ring,
                Err(create::Error::Refused(cause)) => {
                    return Err(Rejected::Refused(Primary::Ring(cause).into()));
                }
                Err(create::Error::Cleanup(state)) => {
                    return Err(recovery.cleanup(Kept::<T>::from(state)));
                }
            };
        let admitted = ring
            .prepare(files, config.range)
            .map_err(Refused::<T>::from)
            .and_then(|()| ring.inspect().map_err(Refused::<T>::from));
        if let Err(primary) = admitted {
            return Err(Kept::<T>::close_ring(ring, primary, recovery.cleanup_slot()).into());
        }
        let range = config.range.map(Range::new);
        let (session, recovery) = Session::try_new(ring, recovery)?;
        let (session, recovery) = session.socket(recovery)?;
        let (session, recovery) = session.receive(recovery)?;
        let (ring, recovery) = session.finish(recovery)?;
        let (mut ring, recovery) = match range {
            Some(range) => ring.accept(range, recovery)?,
            None => (ring, recovery),
        };
        if let Err(cause) = ring.empty(Probe::Ring) {
            return Err(Kept::<T>::close_ring(ring, cause.into(), recovery.cleanup_slot()).into());
        }
        let reader = match ring.registry().sentinel(config.files.get()) {
            Ok(reader) => reader,
            Err(error) => {
                let primary = Primary::Register(error).into();
                return Err(Kept::<T>::close_ring(ring, primary, recovery.cleanup_slot()).into());
            }
        };
        let context = match buffers::Context::try_new(config.receive) {
            Ok(context) => context,
            Err(error) => {
                return Err(Kept::<T>::open(ring, error)
                    .into_result(recovery.cleanup_slot())
                    .into());
            }
        };
        let failed = 'setup: {
            let producer = match buffers::Producer::try_new(&context) {
                Ok(producer) => producer,
                Err(error) => break 'setup Kept::<T>::open(ring, error),
            };
            if let Err(error) = ring
                .registry()
                .buffer(&mut producer.registration(buffers::GROUP))
            {
                break 'setup Kept::<T>::provided(error, ring, producer);
            }
            let owner = owned::Buffered {
                owner: owned::Registered::new(ring, Some(reader)),
                storage: producer,
            };
            return Ok(recovery.ready(Ready { owner }, context.0.into_mapped()));
        };
        Err(failed.close(context, recovery.cleanup_slot()).into())
    }

    fn try_stop<T: complete::Token>(
        ring: Ready<T>,
        context: native::raw::Mapped<Receive>,
    ) -> Result<(), Stopped<T>> {
        const {
            assert!(size_of::<Stopped<T>>() == 10 * size_of::<usize>());
            assert!(align_of::<Stopped<T>>() == align_of::<usize>());
            assert!(size_of::<Result<(), Stopped<T>>>() == 11 * size_of::<usize>());
        }
        Closing::close(ring.try_close(), Region::mapped(context))
    }
}
