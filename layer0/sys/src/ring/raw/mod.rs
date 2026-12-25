//! io_uring submission and completion queues, opcodes and flags

use crate::time;
use std::{cell, ptr, sync::atomic};

mod batch;
mod entries;
mod head;
mod kernel;
mod memory;
mod open;
mod plane;
mod port;
mod queues;
mod stat;

pub use batch::Batch;
pub use entries::Entries;
pub use head::Head;
pub use kernel::Kernel;
pub use memory::Memory;
pub use open::Open;
pub use plane::Plane;
pub use port::Port;
pub use queues::Queues;
pub use stat::Stat;

/// an index shared with the kernel, which one side writes
#[derive(Clone, Copy)]
pub struct Index(ptr::NonNull<atomic::AtomicU32>);

impl Index {
    /// # Safety
    ///
    /// a live aligned word accessed only atomically throughout its use
    pub unsafe fn new(word: ptr::NonNull<atomic::AtomicU32>) -> Self {
        Self(word)
    }

    pub fn word(&self) -> &atomic::AtomicU32 {
        // SAFETY: the mapping keeps this aligned atomic word live
        unsafe { self.0.as_ref() }
    }
}

/// the offset that names no place: the file's own position, and all that a pipe, a socket or a tun has
pub const NOWHERE: u64 = u64::MAX;

/// when io_uring_enter may return, with an absolute monotonic deadline for `At`
#[derive(Clone, Copy)]
pub enum Until {
    Taken,
    Commit,
    At(time::Timespec),
    Event,
}

/// what remains to cancel or reap before the ring can release borrowed memory
pub enum Recall {
    Over,
    Taken,
    Runs,
    Rest,
}

/// which side of a queue writes its rows
pub trait Side {
    const GIVES: bool;
}

/// the side that writes rows
pub enum Give {}
/// the side that reads them
pub enum Take {}

impl Side for Give {
    const GIVES: bool = true;
}

impl Side for Take {
    const GIVES: bool = false;
}

/// how many returns have come, and how many of them were read
#[derive(Clone, Copy)]
pub struct Count {
    pub made: u32,
    pub read: u32,
}

/// the first 48 bytes of an io_uring_sqe
#[repr(C)]
#[derive(Clone, Copy, Debug)]
pub struct Entry {
    pub code: u8,
    pub flags: u8,
    pub priority: u16,
    pub file: i32,
    pub offset: u64,
    pub address: u64,
    pub length: u32,
    pub options: u32,
    pub word: u64,
    pub group: u16,
    pub persona: u16,
    pub index: u32,
}

/// one submission slot of 64 bytes; only a command has a value, and no other request reads it
#[repr(C)]
pub struct Cell(cell::Cell<Entry>, cell::Cell<u64>, u64);

/// an io_uring_cqe completion, with the submission's user_data in `word`
#[repr(C)]
#[derive(Clone, Copy, Debug)]
pub struct Return {
    pub word: u64,
    pub value: i32,
    pub flags: u32,
}

/// an io_uring_buf in a provided buffer ring, whose first slot also holds the tail
#[repr(C)]
#[derive(Clone, Copy)]
pub struct Buf {
    pub address: u64,
    pub length: u32,
    pub id: u16,
    pub tail: u16,
}

const _: () = {
    use std::mem::offset_of;
    assert!(size_of::<Entry>() == 48 && size_of::<Cell>() == 64);
    assert!(size_of::<Return>() == 16 && size_of::<Buf>() == 16 && size_of::<Stat>() == 256);
    assert!(offset_of!(Entry, word) == 32 && offset_of!(Buf, tail) == 14);
};

pub const FSYNC: u8 = 3;
pub const POLL: u8 = 6;
pub const SENDMSG: u8 = 9;
pub const RECVMSG: u8 = 10;
pub const ACCEPT: u8 = 13;
/// ends the request whose word is the address
pub const CANCEL: u8 = 14;
pub const CONNECT: u8 = 16;
pub const CLOSE: u8 = 19;
pub const FACTS: u8 = 21;
pub const READ: u8 = 22;
pub const WRITE: u8 = 23;
pub const SEND: u8 = 26;
pub const RECV: u8 = 27;
pub const OPEN: u8 = 28;
pub const SHUTDOWN: u8 = 34;
pub const RENAME: u8 = 35;
pub const UNLINK: u8 = 36;
pub const FOLDER: u8 = 37;
pub const LINK: u8 = 39;
pub const COMMAND: u8 = 46;
/// commands of a socket: how much its peer has not taken, and to set an option
pub const UNTAKEN: u64 = 1;
pub const OPTION: u64 = 3;
pub const TABLE: u8 = 1;
pub const ASYNC: u8 = 1 << 4;
pub const SELECT: u8 = 1 << 5;
pub const SILENT: u8 = 1 << 6;
pub const FIRST: u16 = 1;
pub const MANY: u16 = 1 << 1;
pub const SELF: u32 = 0x1000;
pub const NEW: u32 = 1;
/// the facts that every disk knows, and of a link its own
pub const BASIC: u32 = 0x7ff;
pub const LINKS: u32 = 0x100;
pub const BENEATH: u64 = 0x04 | 0x08;
pub const WITHIN: u64 = 0x02 | 0x08;
pub const BUFFER: u32 = 1;
pub const MORE: u32 = 1 << 1;
/// the ring's loan bit in user_data, returned unchanged by io_uring
pub const LENT: u64 = 1 << 55;

impl Entry {
    pub const fn new(code: u8, file: i32) -> Self {
        Self {
            code,
            flags: 0,
            priority: 0,
            file,
            offset: 0,
            address: 0,
            length: 0,
            options: 0,
            word: 0,
            group: 0,
            persona: 0,
            index: 0,
        }
    }

    pub const fn is_many(&self) -> bool {
        self.priority & MANY != 0
    }

    pub const fn left(&self) -> u32 {
        if self.is_many() {
            self.index
        } else {
            self.length
        }
    }
}

impl Return {
    pub const fn id(&self) -> u16 {
        (self.flags >> u16::BITS) as u16
    }

    pub const fn buffer(&self) -> Option<u16> {
        if self.flags & BUFFER == 0 {
            None
        } else {
            Some(self.id())
        }
    }

    #[inline(always)]
    pub fn count(&self) -> Result<u32, crate::kernel::Error> {
        match u32::try_from(self.value) {
            Ok(count) => Ok(count),
            Err(_minus) => Err(crate::kernel::Error::negative(self.value.into())),
        }
    }

    #[inline(always)]
    pub fn unit(&self) -> Result<(), crate::kernel::Error> {
        match self.count() {
            Ok(_count) => Ok(()),
            Err(cause) => Err(cause),
        }
    }
}
