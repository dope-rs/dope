use driver::token::Encoded;
mod backend;
use std::{convert::Infallible, mem, num};

pub use backend::Backend;
use dope_sys::{
    Errno, engine,
    engine::{
        admit,
        ring::{Context, config, config::Config},
    },
    io::{
        file, pipe,
        reactor::{complete, complete::Observe, submit},
        socket::{self, accept, gso, option, option::fast, record},
    },
    kernel, memory, probe,
    probe::{receive, session},
    ring::{
        cqe::{
            flags::{Buffer, Flags},
            outcome::Outcome,
        },
        create, enter, map, prepare,
        prepare::inspect,
        ready,
    },
    table::{
        permit,
        token::{self, Codec, host},
    },
};
use o3::mem::{Rejected, slot::Occupied};
use reactor::{
    buffers,
    ring::{Ready, teardown::Resources, wait::Released},
    sq,
};
use reactor::{register::Register, ring::Ring};

use crate::{
    driver::poll::Poll,
    reactor::{buffers::cleanup::Cleanup, cq, op, ring::Session, sq::Borrowed, types},
    sockets::Control,
    system::Fifo,
};

pub mod reactor;

pub mod driver;

mod error;
mod system;

mod sockets;

pub type Observed<T> = complete::Parts<T, Outcome, Flags>;

const _: () = {
    assert!(mem::size_of::<Observed<u64>>() == 2 * mem::size_of::<u64>());
    assert!(mem::align_of::<Observed<u64>>() == mem::align_of::<u64>());
};

type BufferBuild<P> = Rejected<Cleanup, P>;

type Primary = create::Primary<
    create::Cause<kernel::Errno<error::Setup>, kernel::Errno<error::Map>>,
    kernel::Errno<error::Register<20>>,
    kernel::Errno<error::Register<22>>,
>;
type Fault<T> = create::Failure<map::Storage<kernel::Errno<error::Unmap>>, ProbeFault<T>>;

type Identity<T> = <<T as Codec>::Context as host::Context>::Probe;
type Removed<T> = probe::Removed<Identity<T>, Update>;
type Unsupported = inspect::Unsupported<op::Code, kernel::Errno<error::Register<8>>>;
type ProbeFault<T> = probe::Cause<Identity<T>, Observed<T>, kernel::Errno<error::Enter>>;
type Setup =
    session::Primary<kernel::Errno<error::Register<22>>, kernel::Errno<error::Register<23>>>;
type Inspected<T, L> = session::Checked<
    Identity<T>,
    Observed<T>,
    kernel::Errno<error::Enter>,
    Buffer,
    <<L as memory::raw::Receive>::Extent as memory::raw::Extent>::Length,
    <<L as memory::raw::Receive>::Extent as memory::raw::Extent>::Capacity,
    receive::Failure<cq::Capacity, cq::Length>,
>;

pub type PollError = enter::Poll<kernel::Errno<error::Enter>, kernel::Errno<error::Register<24>>>;

type Mapping = map::Map<kernel::Errno<error::Map>>;
type Unmap = map::Failure<kernel::Errno<error::Unmap>>;

type Admission = prepare::Rejection<
    kernel::Errno<error::Register<24>>,
    kernel::Errno<error::Register<13>>,
    kernel::Errno<error::Register<25>>,
>;

type Host<C> = <<C as Context>::Token as token::Codec>::Context;
pub type Update = kernel::Errno<error::Register<6>>;
type Refused<T, L> = error::Primary<
    Identity<T>,
    Observed<T>,
    <<L as memory::raw::Receive>::Extent as memory::raw::Extent>::Length,
    <<L as memory::raw::Receive>::Extent as memory::raw::Extent>::Capacity,
>;
type Cause<C> = Refused<<C as Context>::Token, <C as Context>::Layout>;
type Removal<C> = Removed<<C as Context>::Token>;
pub type Retained<C> = Resources<<C as Context>::Token, <C as Context>::Layout, Cause<C>>;
pub type Release<C> = Released<<C as Context>::Token, <C as Context>::Layout, Removal<C>>;
type Created<'p, C, F> = engine::Rejected<F, Occupied<'p, Retained<C>>, Occupied<'p, Release<C>>>;

type Built<C, G> = (
    Ready<<C as Context>::Token, <C as Context>::Layout>,
    <C as Context>::Tuning,
    buffers::raw::Context<<C as Context>::Layout>,
    <Backend as permit::Source>::Queue<<C as Config<G>>::Generation, <C as Config<G>>::Index>,
);

pub mod raw;
