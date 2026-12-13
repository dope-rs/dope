use core::mem;

use dope_sys::io::reactor::event::kind::{Flight, Native, SendOwned};

mod sealed;
pub(super) use sealed::Sealed;

/// Compile-time proof of one operation class accepted by the driver.
pub trait Class: Sealed<Self> + Copy {
    /// Operation class this marker selects.
    const KIND: Kind;

    /// Protocol code of this class, derived from its single class tag.
    const CODE: Code = Code::new(Self::KIND as u8);
}

impl<F: Flight> Class for F {
    const KIND: Kind = match F::FLIGHT {
        Native::Accept => Kind::Accept,
        Native::Poll => Kind::Poll,
        Native::Recv => Kind::Recv,
        Native::Send | Native::SendOwned => Kind::Send,
        Native::Socket => Kind::Socket,
        Native::Connect => Kind::Connect,
        Native::Open => Kind::Open,
        Native::Tuning => Kind::Tuning,
        Native::Write => Kind::Write,
        Native::Sync => Kind::Sync,
        Native::Read => Kind::Read,
    };
}

/// Opaque operation-class code used only by the route encoder.
#[derive(Clone, Copy, Eq, PartialEq)]
#[repr(transparent)]
pub struct Code(u8);

impl Code {
    pub(crate) const fn new(raw: u8) -> Self {
        Self(raw)
    }

    pub(crate) const fn raw(self) -> u8 {
        self.0
    }

    pub(crate) const fn native(kind: Native) -> Self {
        match kind {
            Native::SendOwned => SendOwned::CODE,
            kind => Self::new(kind as u8),
        }
    }
}

const _: () = assert!(mem::size_of::<Code>() == mem::size_of::<u8>());

#[derive(Clone, Copy, Eq, PartialEq, Debug)]
#[repr(u8)]
pub enum Kind {
    Unspecified = 0,
    Accept = Native::Accept as u8,
    Poll = Native::Poll as u8,
    Recv = Native::Recv as u8,
    Send = Native::Send as u8,
    Socket = Native::Socket as u8,
    Connect = Native::Connect as u8,
    Shutdown = 7,
    Open = Native::Open as u8,
    OneShot = 19,
    ReadyQueue = 21,
    Tuning = Native::Tuning as u8,
    Write = Native::Write as u8,
    Sync = Native::Sync as u8,
    Read = Native::Read as u8,
}

#[derive(Clone, Copy, Debug)]
pub enum Any {}
#[derive(Clone, Copy)]
pub enum Shutdown {}
#[derive(Clone, Copy)]
pub enum OneShot {}
#[derive(Clone, Copy)]
pub enum ReadyQueue {}
impl Sealed<Self> for Any {}
impl Sealed<Self> for Shutdown {}
impl Sealed<Self> for OneShot {}
impl Sealed<Self> for ReadyQueue {}
impl Class for Any {
    const KIND: Kind = Kind::Unspecified;
}

impl Class for Shutdown {
    const KIND: Kind = Kind::Shutdown;
}

impl Class for OneShot {
    const KIND: Kind = Kind::OneShot;
}

impl Class for ReadyQueue {
    const KIND: Kind = Kind::ReadyQueue;
}

const _: () = assert!(mem::size_of::<Native>() == mem::size_of::<Kind>());
