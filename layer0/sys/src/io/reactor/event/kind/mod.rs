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

pub trait Flight: Sealed {
    const FLIGHT: Native = Self::NATIVE;
}

impl<K: Sealed> Flight for K {}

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

impl Sealed for Accept {
    const NATIVE: Native = Native::Accept;
}
impl Sealed for AcceptFd {
    const NATIVE: Native = Native::AcceptFd;
}
impl Sealed for Poll {
    const NATIVE: Native = Native::Poll;
}
impl Sealed for Recv {
    const NATIVE: Native = Native::Recv;
}
impl Sealed for Send {
    const NATIVE: Native = Native::Send;
}
impl Sealed for SendOwned {
    const NATIVE: Native = Native::SendOwned;
}
impl Sealed for Socket {
    const NATIVE: Native = Native::Socket;
}
impl Sealed for Connect {
    const NATIVE: Native = Native::Connect;
}
impl Sealed for Open {
    const NATIVE: Native = Native::Open;
}
impl Sealed for Tuning {
    const NATIVE: Native = Native::Tuning;
}
impl Sealed for Write {
    const NATIVE: Native = Native::Write;
}
impl Sealed for Sync {
    const NATIVE: Native = Native::Sync;
}
impl Sealed for Read {
    const NATIVE: Native = Native::Read;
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
            Socket::FLIGHT => Self::Socket(Witness::NEW),
            Open::FLIGHT => Self::Open(Witness::NEW),
            Accept::FLIGHT => Self::Accept(Witness::NEW),
            AcceptFd::FLIGHT => Self::AcceptFd(Witness::NEW),
            Poll::FLIGHT => Self::Poll(Witness::NEW),
            Recv::FLIGHT => Self::Recv(Witness::NEW),
            Send::FLIGHT => Self::Send(Witness::NEW),
            SendOwned::FLIGHT => Self::SendOwned(Witness::NEW),
            Write::FLIGHT => Self::Write(Witness::NEW),
            Read::FLIGHT => Self::Read(Witness::NEW),
            Connect::FLIGHT => Self::Connect(Witness::NEW),
            Sync::FLIGHT => Self::Sync(Witness::NEW),
            Tuning::FLIGHT => Self::Tuning(Witness::NEW),
        }
    }
}

const _: () = {
    assert!(size_of::<Shape>() == 1);
    assert!(size_of::<Native>() == 1);
};
