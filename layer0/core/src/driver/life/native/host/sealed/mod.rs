use std::{marker, mem, num};

use dope_sys::{
    engine::{
        self, admit,
        register::Interest,
        ring::{
            self, Context,
            config::{Build, Config},
        },
        shutdown::Shutdown,
    },
    io::{
        file,
        reactor::{
            complete::{self, flags::Flow},
            event::{fault, kind},
            ready::{
                self,
                delivery::{Decoded, entry},
                store::{self, config},
            },
        },
        request::Source,
        socket::Prepare,
    },
    memory::buffer,
    table::{permit, token::host},
};
use o3::{base::num::Epoch, depot::map::Plan};

use crate::{
    Backend,
    driver::{
        life::native::{self, Receive},
        receive,
        result::poll::Cause,
        retained::flight,
        route::{self, indices::SlotIndex},
        settings,
    },
    io::{
        event::net::accept,
        fd::handles,
        socket::{option, pending},
    },
};

mod files;

type Trace<N> =
    <N as complete::Observe<fault::Echo<flight::Echo>, handles::PhysicalSlot, Flow>>::Observation;
type Permits<N> = <N as permit::Source>::Queue<Epoch, receive::Index>;
#[derive(Debug)]
pub(crate) struct Host<N = Backend>(marker::PhantomData<N>);

impl<N: Prepare> store::Layout for Host<N> {
    type Receive = Receive;
    type PollFailure = Cause;
    type Capacity = settings::Completion;
}

impl<N: Prepare> entry::Context for Host<N> {
    type Reader = files::Slots;
    type Writer = files::Slots;
    type Outbound = handles::OutboundSlot;
    type Handle = N::Handle;
    type Failure = accept::Failure;

    const LAST: Flow = Flow::Last;
    const MORE: Flow = Flow::More;
}

impl<N> admit::Context for Host<N>
where
    N: file::File + Source<native::Context> + admit::Native,
{
    type Native = N;
    type Inputs = native::Context;
    type Key = flight::Echo;
    type Failure = Cause;
}

impl<N> ready::Driver for Host<N>
where
    N: Prepare
        + permit::Source
        + ready::Source<Self>
        + complete::Observe<fault::Echo<flight::Echo>, handles::PhysicalSlot, Flow>,
    Trace<N>: complete::Capture<fault::Echo<flight::Echo>, handles::PhysicalSlot, Flow>,
{
    type Observation = Trace<N>;

    fn shutdown(interest: Interest) -> Udata {
        let () = Self::LAYOUT;
        match interest {
            Interest::Readable => Udata::READABLE,
            Interest::Closed => Udata::CLOSED,
        }
    }
}

impl<N: Prepare + ready::Source<Self>> ready::raw::Decode for Host<N>
where
    Self: ready::Driver,
    Self: entry::Context<Reader = files::Slots>,
{
    unsafe fn decode(raw: usize) -> Decoded<flight::Echo> {
        if raw == Udata::READABLE.0 {
            return Decoded::Shutdown(Interest::Readable);
        }
        if raw == Udata::CLOSED.0 {
            return Decoded::Shutdown(Interest::Closed);
        }
        match <native::Context as host::Context>::read_key(raw as u64) {
            Some(key) => Decoded::Public(key),
            None => Decoded::Empty,
        }
    }
}

#[derive(Clone, Copy, Debug)]
#[repr(transparent)]
pub(crate) struct Udata(usize);

impl Udata {
    const READABLE: Self = Self(usize::MAX);
    const CLOSED: Self = Self(usize::MAX - 1);
}

impl From<flight::Echo> for Udata {
    fn from(key: flight::Echo) -> Self {
        const { assert!(flight::Echo::BITS < usize::BITS) };
        Self(usize::from(key))
    }
}

impl From<Udata> for usize {
    fn from(data: Udata) -> Self {
        data.0
    }
}

impl<N> config::Config<settings::Plan<'_>> for Host<N>
where
    Self: ready::Driver<Receive = Receive, Reader = files::Slots, Capacity = settings::Completion>,
{
    type Generation = Epoch;
    type Index = receive::Index;

    fn config(plan: &settings::Plan<'_>) -> config::Build<Self> {
        let config = plan.config();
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
    N: ring::Source<native::Context, Receive, { option::MAX_STREAM_OPTIONS }>
        + complete::Observe<N::Token>,
{
    type Observation = <N as complete::Observe<N::Token>>::Observation;
    type Token = N::Token;
    type Layout = Receive;
    type Tuning = N::Tuning;
}

impl<N> Config<settings::Plan<'_>> for Host<N>
where
    N: ring::Source<native::Context, Receive, { option::MAX_STREAM_OPTIONS }>
        + permit::Source
        + engine::Source<Self, Backend: engine::Buffer<Token: buffer::raw::Token>>,
    Self: Context<Layout = Receive>,
{
    type Generation = Epoch;
    type Index = receive::Index;

    fn config(plan: &settings::Plan<'_>) -> Build<Self::Layout> {
        let config = plan.config();
        let () = Self::RING;
        let queues = config.queue_layout();
        let files = config.file_slots();
        Build {
            submit: num::NonZero::<u32>::MIN.saturating_add(queues.submission().get() - 1),
            complete: num::NonZero::<u32>::MIN.saturating_add(queues.completion().get() - 1),
            defer: matches!(config.progress(), settings::Progress::BatchedWhenSupported),
            files: files.bound(),
            receivers: plan.receivers(),
            range: files.accept_slot().map(SlotIndex::position),
            receive: Receive(config.receive()),
        }
    }
}

impl<N> Host<N>
where
    N: ring::Source<native::Context, Receive, { option::MAX_STREAM_OPTIONS }>
        + permit::Source
        + engine::Source<Self, Backend: engine::Buffer<Token: buffer::raw::Token>>,
{
    const RING: () = {
        let () = N::LAYOUT;
        type Engine<N> = <N as engine::Source<Host<N>>>::Backend;
        type Index<N> = <<Engine<N> as engine::Buffer>::Token as buffer::raw::Token>::Index;
        type Closing<N> = <Engine<N> as Shutdown>::State;
        let word = mem::size_of::<usize>();
        assert!(usize::BITS >= u32::BITS);
        assert!(mem::size_of::<(Index<N>, settings::Buffers)>() == mem::size_of::<u32>());
        assert!(mem::align_of::<(Index<N>, settings::Buffers)>() == mem::align_of::<u16>());
        assert!(
            mem::size_of::<Permits<N>>()
                == (3 * mem::size_of::<u32>()).next_multiple_of(mem::align_of::<usize>()) + word
        );
        assert!(mem::align_of::<Permits<N>>() == mem::align_of::<usize>());
        assert!(mem::size_of::<Closing<N>>() == 13 * word);
        assert!(mem::align_of::<Closing<N>>() == mem::align_of::<usize>());
        assert!(mem::size_of::<Result<(), Closing<N>>>() == mem::size_of::<Closing<N>>());
    };
}

impl<N> Host<N>
where
    N: Prepare
        + ready::Source<Self>
        + permit::Source
        + complete::Observe<fault::Echo<flight::Echo>, handles::PhysicalSlot, Flow>,
{
    const LAYOUT: () = {
        let () = N::LAYOUT;
        let word = mem::size_of::<usize>();
        assert!(mem::size_of::<Permits<N>>() == 0);
        assert!(mem::align_of::<Permits<N>>() == 1);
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
    C: kind::Flight,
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
