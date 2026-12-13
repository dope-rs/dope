use std::mem;

use dope_sys::{
    engine::{self, Rejected, ring::config::Build},
    io::{Close, reactor::complete},
    memory::buffer::{
        self,
        provided::{Context as _, Producer as _},
    },
    probe::Probe,
    ring::create,
    thread,
};
use o3::{buffer::storage::provided::native, mem::slot::Vacant};

use crate::{
    Backend, Primary, Refused, Removed, Ring, SetupError,
    reactor::{
        Held,
        buffers::{self, probe::Canary},
        mappings::Region,
        register::owned::{self, Closing},
        ring::{
            self, Ready, Session,
            teardown::Resources,
            wait::{Range, Released},
        },
        sq,
    },
};

type Opened<'p, T, L, Q> = Result<
    (Ready<T, L>, native::raw::Mapped<L>, Vacant<'p, Q>),
    SetupError<'p, T, L, Refused<T, L>>,
>;
type Kept<T, L> = Resources<T, L, Refused<T, L>>;
type Freed<T, L> = Released<T, L, Removed>;
type Stopped<T, L, S> = Closing<Region, Held<<Ready<T, L> as Close>::State, Box<[S]>>>;

impl engine::raw::Native for Backend {
    const SYNC_CLOSE: bool = false;

    type Ring<T: complete::Token, L: buffer::Receive> = Ready<T, L>;
    type Slot = sq::Fixed;
    type Poll = crate::PollError;
    type Update = crate::Update;
    type Pool<L: buffer::Receive> = native::raw::Mapped<L>;
    type Refuse<T: complete::Token, L: buffer::Canary> = Refused<T, L>;
    type Removed = Removed;
    type Kept<T: complete::Token, L: buffer::Canary> = Kept<T, L>;
    type Freed<T: complete::Token, L: buffer::Canary> = Freed<T, L>;
    type Stopped<T: complete::Token, L: buffer::Receive, S> = Stopped<T, L, S>;

    unsafe fn try_new<'p, T, L, Q>(
        config: Build<L>,
        recovery: &'p mut engine::raw::Recovery<Kept<T, L>, Freed<T, L>, Q>,
    ) -> Opened<'p, T, L, Q>
    where
        T: complete::Token,
        L: buffer::Canary,
    {
        const {
            let word = size_of::<usize>();
            assert!(size_of::<buffers::Context<L>>() == 2 * word + size_of::<L>());
            assert!(size_of::<buffers::Producer<L>>() == 5 * word);
            assert!(
                size_of::<Canary<L>>()
                    == size_of::<buffers::Context<L>>() + size_of::<buffers::Producer<L>>()
            );
        }
        let mut ring: Ring<T> =
            match ring::ffi::Map::open(config.submit, config.complete, config.defer) {
                Ok(ring) => ring,
                Err(create::Error::Refused(cause)) => {
                    return Err(Rejected::Refused(Primary::Ring(cause).into()));
                }
                Err(create::Error::Cleanup(state)) => {
                    return Err(recovery.cleanup(Kept::<T, L>::from(state)));
                }
            };
        let admitted = ring
            .prepare(config.files, config.range)
            .map_err(Refused::<T, L>::from)
            .and_then(|()| ring.inspect().map_err(Refused::<T, L>::from));
        if let Err(primary) = admitted {
            return Err(Kept::<T, L>::close_ring(ring, primary, recovery.cleanup_slot()).into());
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
            return Err(
                Kept::<T, L>::close_ring(ring, cause.into(), recovery.cleanup_slot()).into(),
            );
        }
        let context = match buffers::Context::new(config.receive) {
            Ok(context) => context,
            Err(error) => {
                return Err(Kept::<T, L>::open(ring, error)
                    .into_result(recovery.cleanup_slot())
                    .into());
            }
        };
        let failed = 'setup: {
            let producer = match buffers::Producer::new(&context) {
                Ok(producer) => producer,
                Err(error) => break 'setup Kept::<T, L>::open(ring, error),
            };
            let mut attempt = mem::MaybeUninit::uninit();
            let mut ring = match ring.try_register(Vacant::new(&mut attempt)) {
                Ok(ring) => ring,
                Err(attempt) => {
                    break 'setup Kept::<T, L>::registration(attempt.take().0, producer);
                }
            };
            if let Err(error) = ring
                .registry()
                .buffer(&mut producer.registration(buffers::GROUP))
            {
                break 'setup Kept::<T, L>::provided(error, ring, producer);
            }
            let owner = owned::Buffered {
                owner: ring,
                storage: producer,
            };
            return Ok((Ready { owner }, context.0.into_mapped(), recovery.ready()));
        };
        Err(failed.close(context, recovery.cleanup_slot()).into())
    }

    fn try_stop<T: complete::Token, L: buffer::Receive, S>(
        ring: Ready<T, L>,
        context: native::raw::Mapped<L>,
        keep: Box<[S]>,
    ) -> Result<(), Stopped<T, L, S>> {
        close::<T, L, S>(ring.try_close(), context, keep)
    }

    unsafe fn try_end<T: complete::Token, L: buffer::Receive, S>(
        ring: Ready<T, L>,
        context: native::raw::Mapped<L>,
        keep: Box<[S]>,
        ended: thread::raw::Ended,
    ) -> Result<(), Stopped<T, L, S>> {
        close::<T, L, S>(ring.try_end(ended), context, keep)
    }
}

fn close<T, L: buffer::Receive, S>(
    closed: Result<(), <Ready<T, L> as Close>::State>,
    context: native::raw::Mapped<L>,
    keep: Box<[S]>,
) -> Result<(), Stopped<T, L, S>> {
    const {
        assert!(size_of::<Stopped<T, L, S>>() == 13 * size_of::<usize>());
        assert!(align_of::<Stopped<T, L, S>>() == align_of::<usize>());
        assert!(size_of::<Result<(), Stopped<T, L, S>>>() == size_of::<Stopped<T, L, S>>());
    }
    let closed = closed.map_err(|owner| Held::new(owner, keep));
    Closing::close(closed, Region::mapped(context))
}
