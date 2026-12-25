use crate::{
    file, kernel, ring,
    socket::{self, msg, option},
};
use std::{net, os, time};

mod calls;
mod sealed;

pub use sealed::{engine::Engine, reader::Reader, rows::Rows, taken::Taken};

pub const MOST: usize = 64;

/// the direction an entry waits for
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Way {
    In,
    Out,
}

/// the calls that differ between systems, and their readiness queue
pub trait Posix: Sized {
    const STAGE: i32;
    type Host: socket::Prepare + option::Source;

    fn new() -> Result<Self, ring::Refuse>;
    fn arm(&mut self, file: os::fd::BorrowedFd<'_>, way: Way, slot: u32);
    fn wait<'a>(
        &mut self,
        limit: Option<time::Duration>,
        found: &'a mut [(u32, Way); MOST],
    ) -> Result<&'a [(u32, Way)], kernel::Error>;
    fn accept(
        door: os::fd::BorrowedFd<'_>,
    ) -> Result<(os::fd::OwnedFd, Option<net::SocketAddr>), kernel::Error>;
    fn open(
        dir: os::fd::BorrowedFd<'_>,
        name: &std::ffi::CStr,
        how: [u64; 3],
    ) -> Result<os::fd::OwnedFd, kernel::Error>;
    fn link(files: [os::fd::BorrowedFd<'_>; 2], name: &std::ffi::CStr)
    -> Result<(), kernel::Error>;
    fn rename(
        dirs: [os::fd::BorrowedFd<'_>; 2],
        names: [&std::ffi::CStr; 2],
        kind: file::Rename,
    ) -> Result<(), kernel::Error>;
    fn sync(file: os::fd::BorrowedFd<'_>) -> Result<(), kernel::Error>;
}

/// a decoded entry and what it lends
pub enum Call<'a> {
    /// the request with this word
    Cancel(u64),
    Close(u32),
    Disk(os::fd::BorrowedFd<'a>, Disk<'a>),
    Flow(u32, Flow<'a>),
}

/// an operation on a registered file
pub enum Flow<'a> {
    Accept(Guest<'a>),
    Connect(socket::Addr<'a>),
    Listen,
    Mail(&'a msg::Message),
    /// an option of the socket: level and name, and its value
    Option([libc::c_int; 2], libc::c_int),
    Pick(u32),
    Poll(libc::c_short),
    Recv(&'a mut [u8]),
    Reset,
    Send(&'a [u8]),
    Shut(socket::How),
    /// how much the peer has not taken
    Untaken,
    Write(&'a [u8]),
}

/// an operation on a plain descriptor; bytes without an offset have no place
pub enum Disk<'a> {
    Connect(socket::Addr<'a>),
    Facts(&'a std::ffi::CStr, &'a mut ring::raw::Stat),
    Folder(&'a std::ffi::CStr, u32),
    Link(os::fd::BorrowedFd<'a>, &'a std::ffi::CStr),
    Open(&'a std::ffi::CStr, [u64; 3]),
    Read(&'a mut [u8], Option<crate::fd::Offset>),
    Rename(
        &'a std::ffi::CStr,
        os::fd::BorrowedFd<'a>,
        &'a std::ffi::CStr,
        file::Rename,
    ),
    Sync,
    Unlink(&'a std::ffi::CStr),
    Write(&'a [u8], Option<crate::fd::Offset>),
}

/// where an accepted connection goes, and its peer's address if asked for
pub struct Guest<'a> {
    pub into: u32,
    name: &'a mut [u8],
    len: Option<&'a mut libc::socklen_t>,
}

impl Guest<'_> {
    pub fn greet(self, name: &[u8]) {
        let count = name.len().min(self.name.len());
        self.name[..count].copy_from_slice(&name[..count]);
        if let Some(len) = self.len {
            *len = name.len() as libc::socklen_t;
        }
    }
}

/// the next provided buffer, consumed only when it lands
pub struct Page<'a> {
    pub room: &'a mut [u8],
    flags: u32,
    head: &'a mut u16,
}

impl Page<'_> {
    pub const fn land(self) -> u32 {
        *self.head = self.head.wrapping_add(1);
        self.flags
    }
}

const _: () = assert!(size_of::<Taken>() == size_of::<ring::raw::Entry>());
