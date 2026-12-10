use std::marker::PhantomData;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[repr(u8)]
pub enum Native {
    Accept = 1,
    Recv = 2,
    Send = 3,
    Poll = 4,
    Socket = 5,
    Connect = 6,
    AcceptFd = 8,
    Open = 11,
    Tuning = 25,
    Write = 28,
    Sync = 29,
    Read = 30,
    SendOwned = 31,
}

mod sealed;
pub(in crate::io::reactor::event) use sealed::Sealed;

pub trait Flight: Sealed + Copy {
    const FLIGHT: Native;
}

#[derive(Clone, Copy)]
pub enum Accept {}
#[derive(Clone, Copy)]
pub enum AcceptFd {}
#[derive(Clone, Copy)]
pub enum Poll {}
#[derive(Clone, Copy)]
pub enum Recv {}
#[derive(Clone, Copy)]
pub enum Send {}
#[derive(Clone, Copy)]
pub enum SendOwned {}
#[derive(Clone, Copy)]
pub enum Socket {}
#[derive(Clone, Copy)]
pub enum Connect {}
#[derive(Clone, Copy)]
pub enum Open {}
#[derive(Clone, Copy)]
pub enum Tuning {}
#[derive(Clone, Copy)]
pub enum Write {}
#[derive(Clone, Copy)]
pub enum Sync {}
#[derive(Clone, Copy)]
pub enum Read {}

impl Sealed for Accept {}
impl Sealed for AcceptFd {}
impl Sealed for Poll {}
impl Sealed for Recv {}
impl Sealed for Send {}
impl Sealed for SendOwned {}
impl Sealed for Socket {}
impl Sealed for Connect {}
impl Sealed for Open {}
impl Sealed for Tuning {}
impl Sealed for Write {}
impl Sealed for Sync {}
impl Sealed for Read {}

impl Flight for Accept {
    const FLIGHT: Native = Native::Accept;
}
impl Flight for AcceptFd {
    const FLIGHT: Native = Native::AcceptFd;
}

impl Flight for Poll {
    const FLIGHT: Native = Native::Poll;
}
impl Flight for Recv {
    const FLIGHT: Native = Native::Recv;
}
impl Flight for Send {
    const FLIGHT: Native = Native::Send;
}
impl Flight for SendOwned {
    const FLIGHT: Native = Native::SendOwned;
}
impl Flight for Socket {
    const FLIGHT: Native = Native::Socket;
}
impl Flight for Connect {
    const FLIGHT: Native = Native::Connect;
}
impl Flight for Open {
    const FLIGHT: Native = Native::Open;
}
impl Flight for Tuning {
    const FLIGHT: Native = Native::Tuning;
}
impl Flight for Write {
    const FLIGHT: Native = Native::Write;
}
impl Flight for Sync {
    const FLIGHT: Native = Native::Sync;
}
impl Flight for Read {
    const FLIGHT: Native = Native::Read;
}

#[derive(Clone, Copy)]
pub struct Witness<K: Flight>(PhantomData<K>);

impl<K: Flight> Witness<K> {
    const NEW: Self = Self(PhantomData);
}

#[derive(Clone, Copy)]
#[repr(u8)]
pub enum Shape {
    Socket(Witness<Socket>),
    Open(Witness<Open>),
    Accept(Witness<Accept>),
    AcceptFd(Witness<AcceptFd>),
    Poll(Witness<Poll>),
    Recv(Witness<Recv>),
    Send(Witness<Send>),
    SendOwned(Witness<SendOwned>),
    Write(Witness<Write>),
    Read(Witness<Read>),
    Connect(Witness<Connect>),
    Sync(Witness<Sync>),
    Tuning(Witness<Tuning>),
}

impl From<Native> for Shape {
    fn from(native: Native) -> Self {
        match native {
            Native::Socket => Self::Socket(Witness::NEW),
            Native::Open => Self::Open(Witness::NEW),
            Native::Accept => Self::Accept(Witness::NEW),
            Native::AcceptFd => Self::AcceptFd(Witness::NEW),
            Native::Poll => Self::Poll(Witness::NEW),
            Native::Recv => Self::Recv(Witness::NEW),
            Native::Send => Self::Send(Witness::NEW),
            Native::SendOwned => Self::SendOwned(Witness::NEW),
            Native::Write => Self::Write(Witness::NEW),
            Native::Read => Self::Read(Witness::NEW),
            Native::Connect => Self::Connect(Witness::NEW),
            Native::Sync => Self::Sync(Witness::NEW),
            Native::Tuning => Self::Tuning(Witness::NEW),
        }
    }
}

const _: () = {
    assert!(size_of::<Shape>() == 1);
    assert!(size_of::<Native>() == 1);
};
