use core::mem;

use dope_sys::io::reactor::event::kind::{
    self, Accept, Connect, Native, Open, Read, Recv, Send, SendOwned, Shape, Socket, Sync, Tuning,
    Write,
};

mod sealed;
pub(super) use sealed::Sealed;

/// Compile-time proof of one operation class accepted by the driver.
pub trait Class: Sealed + Copy {
    /// Operation class this marker selects.
    const KIND: Kind;

    /// Protocol code of this class, derived from its single class tag.
    const CODE: Code = Code::new(Self::KIND as u8);
}

/// An operation class which can own one native flight.
///
/// An unclassified target cannot enter the flight arena:
///
/// Framework controls do not own native flights:
pub trait Flight: Class + kind::Flight {}

impl<C: Class + kind::Flight> Flight for C {}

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
            Native::SendOwned => Self::new(Kind::Send as u8),
            kind => Self::new(kind as u8),
        }
    }
}

const _: () = assert!(mem::size_of::<Code>() == mem::size_of::<u8>());

#[derive(Clone, Copy, Eq, PartialEq, Debug)]
#[repr(u8)]
pub enum Kind {
    Unspecified = 0,
    Accept = 1,
    Recv = 2,
    Send = 3,
    Socket = 5,
    Connect = 6,
    Shutdown = 7,
    Open = 11,
    OneShot = 19,
    TaskQueue = 21,
    Tuning = 25,
    Write = 28,
    Sync = 29,
    Read = 30,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[repr(transparent)]
pub struct Unknown(u8);

#[derive(Clone, Copy, Debug)]
pub enum Any {}
#[derive(Clone, Copy)]
pub enum Shutdown {}
#[derive(Clone, Copy)]
pub enum OneShot {}
#[derive(Clone, Copy)]
pub enum TaskQueue {}
impl Sealed for Any {}
impl Sealed for Shutdown {}
impl Sealed for OneShot {}
impl Sealed for TaskQueue {}
impl Class for Any {
    const KIND: Kind = Kind::Unspecified;
}

impl Class for Accept {
    const KIND: Kind = Kind::Accept;
}

impl Class for Recv {
    const KIND: Kind = Kind::Recv;
}

impl Class for Send {
    const KIND: Kind = Kind::Send;
}

impl Class for SendOwned {
    const KIND: Kind = Kind::Send;
}

impl Class for Socket {
    const KIND: Kind = Kind::Socket;
}

impl Class for Connect {
    const KIND: Kind = Kind::Connect;
}

impl Class for Shutdown {
    const KIND: Kind = Kind::Shutdown;
}

impl Class for Open {
    const KIND: Kind = Kind::Open;
}

impl Class for OneShot {
    const KIND: Kind = Kind::OneShot;
}

impl Class for TaskQueue {
    const KIND: Kind = Kind::TaskQueue;
}

impl Class for Tuning {
    const KIND: Kind = Kind::Tuning;
}

impl Class for Write {
    const KIND: Kind = Kind::Write;
}

impl Class for Sync {
    const KIND: Kind = Kind::Sync;
}

impl Class for Read {
    const KIND: Kind = Kind::Read;
}

impl Unknown {
    pub(crate) const fn new(raw: u8) -> Self {
        Self(raw)
    }
}

const _: () = {
    assert!(mem::size_of::<Shape>() == 1);
    assert!(mem::size_of::<Native>() == mem::size_of::<Kind>());
};
