use dope_sys::{
    engine::register::Interest,
    io::{
        file::File,
        reactor::{
            complete::flags::Flow,
            event::{fault, kind},
        },
    },
};

use self::poll::file;
pub(crate) mod poll;
use std::{marker, mem, num};

use dope_sys::{
    engine,
    engine::{
        admit,
        ring::{
            Context,
            config::{Build, Config},
        },
    },
    io::{
        reactor::{
            complete, read, ready,
            ready::{
                delivery::entry,
                store,
                store::{Exec, config, submit},
            },
            retry,
        },
        request::Source,
        socket::{Prepare, option::tuning},
    },
    memory::{buffer, buffer::provided},
    probe, ring, table,
    table::{change, permit, token},
};
use o3::depot::map::Plan;

use crate::{
    driver::{
        life::{
            domain,
            native::{
                self, Receive,
                host::poll::{events, files},
                request,
            },
        },
        receive,
        result::poll::Cause,
        retained::flight,
        route::{self, indices::SlotIndex, kind::Class, table::Capacity},
        schedule::ready::Stored,
        settings,
    },
    io::{
        fd::handles,
        socket::{option, pending},
    },
};

type Done<N> = <N as entry::Source>::Event<events::Context<N>, Received<N>>;
type ReadyPoll<N> = <N as ready::Source>::Poll<files::Slots, Cause>;
type PollState<N> = <N as ready::Source>::State<poll::Context<N>>;
type DoneQueue<N> = <N as complete::Source>::Queue<Done<N>, settings::Completion>;
type Vacancy<'a, N> = <DoneQueue<N> as complete::Queue>::Vacancy<'a>;
type Trace<N> =
    <N as complete::Observe<fault::Echo<flight::Echo>, handles::PhysicalSlot, Flow>>::Observation;
type Files<N> = <N as table::Source>::Files<files::Slots>;
type Reader<'a, N> = <N as read::Source>::Arm<'a, files::Slots, Done<N>, ReadyPoll<N>>;
type ReadSlot<N> = <N as read::Source>::Entry<files::Slots>;
type Registry<N> = <N as read::Source>::Registry<files::Slots>;
type Data<N> = <N as retry::Source>::Send<files::Slots>;
type Pending<N> = <N as retry::Source>::Pending<files::Slots>;
type Writes<N> = <N as retry::Source>::State<Pending<N>>;
type Retry<'a, N> = <N as retry::Source>::Retry<'a, files::Slots, Done<N>, ReadyPoll<N>>;
type Pool<N> = <N as buffer::Source>::Pool<Receive>;
type Received<N> = <Pool<N> as buffer::Pool>::Buffer;
type Permits<N> = <N as permit::Source>::Queue<Stored, receive::Index>;

/// Binds a selected native owner to this driver's typed completion contracts.
#[derive(Debug)]
pub(crate) struct Host<N>(marker::PhantomData<fn() -> N>);

impl<N> admit::Context for Host<N>
where
    N: File + Source<request::Context> + admit::Native,
{
    type Native = N;
    type Inputs = request::Context;
    type Key = flight::Echo;
    type Failure = Cause;
}

impl<N> submit::Context for Host<N>
where
    N: buffer::Source + entry::Source + Prepare,
    Self: ready::Driver<Context: Exec<Key = flight::Echo, Event = Done<N>>>,
{
    type Outbound = handles::OutboundSlot;
    type Handle = N::Handle;
    type Created = Done<N>;
    type File = file::File<N>;

    fn file(key: flight::Echo) -> Self::File {
        file::File::<N>::new(key)
    }
}

impl<N> ready::Driver for Host<N>
where
    N: ready::Source
        + read::Source
        + retry::Source
        + entry::Source
        + complete::Source
        + permit::Source
        + Source<request::Context>
        + Prepare
        + complete::Observe<fault::Echo<flight::Echo>, handles::PhysicalSlot, Flow>,
{
    type Observation = Trace<N>;
    type Context = poll::Context<N>;
    type State = PollState<N>;
    type Queue = DoneQueue<N>;

    fn shutdown(interest: Interest) -> events::Udata {
        let () = Self::LAYOUT;
        events::Udata::Shutdown(interest)
    }
}

impl<N> config::Config<settings::Config> for Host<N>
where
    Self: ready::Driver<
            Context: store::Context<
                Pool: buffer::Pool<Layout = Receive>,
                Slots: table::raw::Slots<Layout = settings::FileSlots>,
            >,
            Queue: complete::Queue<Capacity = settings::Completion>,
        >,
{
    type Key = Stored;
    type Index = receive::Index;

    fn config(config: &settings::Config) -> config::Build<Self> {
        let slots = config.file_slots();
        config::Build {
            receive: Receive(config.receive()),
            slots,
            plan: Plan::from_bounded(slots.bound()),
            capacity: config.queue_layout().completion(),
        }
    }
}

impl<N> Context for Host<N>
where
    N: tuning::Source + provided::Source + ring::Source + token::Source,
    N: complete::Observe<<N as token::Source>::Token<native::Context>>,
{
    type Observation = <N as complete::Observe<Self::Token>>::Observation;
    type Token = <N as token::Source>::Token<native::Context>;
    type Layout = Receive;
    type Tuning = N::Table<flight::Echo, { option::MAX_STREAM_OPTIONS }>;
}

impl<N> Config<settings::Config> for Host<N>
where
    N: probe::Source
        + provided::Source
        + permit::Source
        + token::Source
        + engine::Source<Self, Backend: engine::Buffer>,
    Self: Context<Layout = Receive>,
{
    type Key = Stored;
    type Index = receive::Index;

    fn config(config: &settings::Config) -> Build<Self::Layout> {
        let () = Self::RING;
        let queues = config.queue_layout();
        let files = config.file_slots();
        Build {
            submit: num::NonZero::<u32>::MIN.saturating_add(queues.submission().get() - 1),
            complete: num::NonZero::<u32>::MIN.saturating_add(queues.completion().get() - 1),
            defer: matches!(config.progress(), settings::Progress::BatchedWhenSupported),
            files: files.bound(),
            range: files.accept_slot().map(SlotIndex::position),
            receive: Receive(config.receive()),
        }
    }
}

impl<N> Host<N>
where
    N: probe::Source
        + provided::Source
        + permit::Source
        + token::Source
        + engine::Source<Self, Backend: engine::Buffer>,
{
    const RING: () = {
        type Received<N> = <N as provided::Source>::Context<Receive>;
        type Producer<N> = <N as provided::Source>::Producer<Receive>;
        type Canary<N> = <N as provided::Source>::Canary<Receive>;
        /// Registered close retains one fd, authority, and two mappings through unregister.
        /// Its exclusive phases preserve the exact unregister or unmap failure.
        /// Producer storage, tuning, and receive context remain owned until release.
        type Closing<N> = domain::raw::Closing<<N as engine::Source<Host<N>>>::Backend>;
        let word = mem::size_of::<usize>();
        assert!(usize::BITS >= u32::BITS);
        assert!(mem::size_of::<Received<N>>() == 2 * word + mem::size_of::<Receive>());
        assert!(mem::size_of::<Producer<N>>() == 5 * word);
        assert!(mem::size_of::<(N::Index, settings::Buffers)>() == mem::size_of::<u32>());
        assert!(mem::align_of::<(N::Index, settings::Buffers)>() == mem::align_of::<u16>());
        assert!(
            mem::size_of::<Canary<N>>()
                == mem::size_of::<Received<N>>() + mem::size_of::<Producer<N>>()
        );
        assert!(
            mem::size_of::<Permits<N>>()
                == (3 * mem::size_of::<u32>()).next_multiple_of(mem::align_of::<usize>()) + word
        );
        assert!(mem::align_of::<Permits<N>>() == mem::align_of::<usize>());
        assert!(mem::size_of::<Closing<N>>() == 18 * word);
        assert!(mem::align_of::<Closing<N>>() == mem::align_of::<usize>());
        assert!(mem::size_of::<Result<(), Closing<N>>>() == mem::size_of::<Closing<N>>());
    };
}

impl<N> Host<N>
where
    N: ready::Source
        + read::Source
        + retry::Source
        + entry::Source
        + complete::Source
        + permit::Source
        + Source<request::Context>
        + Prepare
        + complete::Observe<fault::Echo<flight::Echo>, handles::PhysicalSlot, Flow>,
{
    const LAYOUT: () = {
        type Changes<N> = <Files<N> as table::Files<files::Slots>>::Changes;
        let word = mem::size_of::<usize>();
        assert!(mem::size_of::<Permits<N>>() == 0);
        assert!(mem::align_of::<Permits<N>>() == 1);
        assert!(mem::size_of::<DoneQueue<N>>() == 3 * word);
        assert!(mem::size_of::<Vacancy<'_, N>>() == word);
        assert!(mem::size_of::<Done<N>>() == 4 * word);
        assert!(mem::size_of::<complete::Dequeued<Done<N>>>() == 5 * word);
        assert!(mem::size_of::<Option<complete::Dequeued<Done<N>>>>() == 5 * word);
        assert!(
            mem::size_of::<PollState<N>>()
                == mem::size_of::<(Writes<N>, Files<N>, ReadyPoll<N>, Registry<N>, Pool<N>)>()
        );
        assert!(mem::size_of::<Data<N>>() == 2 * word);
        assert!(mem::size_of::<<Changes<N> as change::Changes>::Id>() == mem::size_of::<u64>());
        assert!(mem::size_of::<<Changes<N> as change::Changes>::Tail<'_>>() == word);
        assert!(
            mem::size_of::<Files<N>>()
                == mem::size_of::<(
                    Box<[Option<<Files<N> as table::Files<files::Slots>>::Handle>]>,
                    Capacity,
                    o3::depot::index::set::State,
                    Capacity,
                    Changes<N>
                )>()
        );
        assert!(mem::size_of::<Trace<N>>() == 3 * word);
    };
}

const _: () = {
    assert!(
        mem::size_of::<Option<std::os::fd::OwnedFd>>()
            <= mem::size_of::<Option<std::os::fd::RawFd>>()
    );
    assert!(mem::size_of::<usize>() == mem::size_of::<u64>());
};

impl<'slot, 'd, N, Tag, C>
    admit::raw::Flight<(
        &'slot flight::raw::Slots<'d, Tag>,
        route::Operation<'d, Tag, C>,
    )> for Host<N>
where
    Tag: route::Tag + route::Select<C>,
    C: Class + kind::Flight,
{
    type Front = flight::raw::Front<'slot, 'd, Tag, C>;
    type Reserved = flight::Reserved<'d, C>;
    type Output = flight::Flight<'d, C>;
    type Error = pending::Cause;

    unsafe fn front(
        (slots, target): (
            &'slot flight::raw::Slots<'d, Tag>,
            route::Operation<'d, Tag, C>,
        ),
    ) -> Result<Self::Front, Self::Error> {
        // SAFETY: native submission keeps this group's free-list loan exclusive.
        unsafe { slots.front(target) }.map_err(|cause| pending::Cause::Submit(cause.into()))
    }
}
