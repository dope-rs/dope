use std::{
    num::{NonZero, NonZeroUsize},
    os::fd::{AsFd as _, AsRawFd as _, RawFd},
};

use dope_kqueue::{
    output::{self, pending, state},
    store::done,
};
use dope_kqueue::{
    reactor::{
        ready::Poll as _,
        retry::{self, State as _},
    },
    table::{Files as _, change},
};
use dope_sys::{
    Errno,
    io::reactor::{
        self,
        complete::{self, Queue as _},
    },
    memory::buffer::Extent,
    table::Install,
};
use o3::{alloc, buffer::bytes::bounded::Value, depot::map::Plan};

use crate::common::{
    Files, Poll,
    cancel::Context,
    slots::{
        Slots,
        inputs::{Layout, Physical},
    },
    socket,
};

type Index = <Slots as change::Slots>::Index;

type State<'a> = state::State<pending::Pending<&'a Context>>;
type Retry<'s, 'a> = output::Retry<'s, &'a Context, Write, Poll>;
type Queue = done::Queue<Write, NonZero<u32>>;

static PAYLOAD: [u8; 4096] = [43; 4096];

#[derive(Debug)]
pub enum Error {
    Allocation(alloc::Error),
    Socket(socket::Error),
    Install(Install<Index>),
    Poll(reactor::Create),
    Vacancy,
}

pub struct Blocked<'a> {
    pub files: Files,
    pub state: State<'a>,
    pub poll: Poll,
    pub queue: Queue,
    pub peer: socket::Peer,
    pub raw: RawFd,
    pub buffered: NonZeroUsize,
}

impl Blocked<'_> {
    pub fn try_new() -> Result<Self, Error> {
        use dope_sys::io::socket::Pending;

        let mut files = Files::try_new(Layout).map_err(Error::Allocation)?;
        let mut state = State::try_new(Plan::fixed::<2>()).map_err(Error::Allocation)?;
        let mut poll = Poll::try_new().map_err(Error::Poll)?;
        let mut queue = Queue::try_new(NonZero::<u32>::MIN).map_err(Error::Allocation)?;
        let (socket, peer, buffered) = socket::try_blocked().map_err(Error::Socket)?;
        let raw = socket.as_fd().as_raw_fd();
        files
            .install(Physical::at::<1>(), socket)
            .map_err(Error::Install)?;
        let vacant = queue.vacant().ok_or(Error::Vacancy)?;
        Retry::new(&mut files, &mut state, &mut poll).send(
            Key::Active,
            Physical::at::<1>(),
            Pending::<()>::bytes(Value::prefix(&PAYLOAD)),
            vacant,
        );
        Ok(Self {
            files,
            state,
            poll,
            queue,
            peer,
            raw,
            buffered,
        })
    }
}

type Length = <() as Extent>::Length;

#[derive(Debug)]
pub enum Outcome {
    Sent(Result<Length, Errno>),
    Connected(Result<(), Errno>),
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Key {
    Active,
    Other,
}

impl From<Key> for usize {
    fn from(_: Key) -> Self {
        1
    }
}

impl From<Key> for NonZeroUsize {
    fn from(key: Key) -> Self {
        Self::MIN.saturating_add(key as usize)
    }
}

#[derive(Debug)]
pub struct Write {
    pub key: Key,
    pub result: Outcome,
}

impl complete::Event for Write {
    type Key = Key;
    fn token(&self) -> Option<Key> {
        Some(self.key)
    }
    fn is_terminal(&self) -> bool {
        true
    }
}

impl retry::Complete<&Context> for Write {
    fn sent(key: Key, result: Result<Length, Errno>) -> Self {
        Self {
            key,
            result: Outcome::Sent(result),
        }
    }
    fn connected(key: Key, result: Result<(), Errno>) -> Self {
        Self {
            key,
            result: Outcome::Connected(result),
        }
    }
}
