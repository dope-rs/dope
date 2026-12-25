use crate::{
    fd, kernel,
    ring::{self, soft},
    socket,
};

/// a submitted entry; its memory stays lent until it completes
pub struct Taken(pub(super) ring::raw::Entry);

impl From<&Taken> for ring::raw::Entry {
    fn from(taken: &Taken) -> Self {
        taken.0
    }
}

fn at<T>(address: u64) -> *mut T {
    use std::ptr::with_exposed_provenance_mut;
    with_exposed_provenance_mut(address as usize)
}

fn span(address: u64, count: usize) -> *mut [u8] {
    use std::ptr::slice_from_raw_parts_mut;
    slice_from_raw_parts_mut(at(address), count)
}

fn place(index: u32) -> u32 {
    let Some(slot) = index.checked_sub(1) else {
        kernel::raw::Native::invalid(format_args!("ring entry without its place"));
    };
    slot
}

fn offset(actual: u64) -> Result<Option<fd::Offset>, kernel::Error> {
    use crate::ring::raw::NOWHERE;
    if actual == NOWHERE {
        return Ok(None);
    }
    match fd::Offset::new(actual) {
        Ok(offset) => Ok(Some(offset)),
        Err(_beyond) => Err(kernel::Error::EINVAL),
    }
}

fn how(way: u32) -> socket::How {
    let ways = [socket::How::Read, socket::How::Write, socket::How::Both];
    let Some(how) = ways.into_iter().find(|how| *how as u32 == way) else {
        kernel::raw::Native::invalid(format_args!("ring shutdown {way}"));
    };
    how
}

#[cold]
fn unknown(code: u8) -> ! {
    kernel::raw::Native::invalid(format_args!("ring operation {code}"))
}

impl Taken {
    /// `value`: where an option's value lies, which never moves
    pub(super) fn new(mut entry: ring::raw::Entry, value: u64) -> Self {
        use crate::ring::raw::COMMAND;
        if entry.code == COMMAND && entry.offset == ring::raw::OPTION {
            // SAFETY: `Entries::option` took a static integer
            entry.length = unsafe { *at::<u32>(value) };
        }
        Self(entry)
    }

    pub fn call(&mut self) -> Result<soft::Call<'_>, kernel::Error> {
        use crate::ring::raw::{
            ACCEPT, CANCEL, CLOSE, COMMAND, CONNECT, FACTS, FOLDER, FSYNC, LINK, OPEN, POLL, READ,
            RECV, RECVMSG, RENAME, SELECT, SEND, SENDMSG, SHUTDOWN, TABLE, UNLINK, UNTAKEN, WRITE,
        };
        use libc::c_short;
        let entry = self.0;
        let slot = entry.file.cast_unsigned();
        let is_own = entry.flags & TABLE != 0;
        let picks = entry.flags & SELECT != 0;
        let plain = match entry.code {
            CANCEL => return Ok(soft::Call::Cancel(entry.address)),
            CLOSE => return Ok(soft::Call::Close(place(entry.index))),
            _ if !is_own => None,
            POLL => Some(soft::Flow::Poll(entry.options as c_short)),
            RECV if picks => Some(soft::Flow::Pick(entry.length)),
            RECVMSG if picks => Some(soft::Flow::Listen),
            SHUTDOWN => Some(soft::Flow::Shut(how(entry.length))),
            COMMAND if entry.offset == ring::raw::OPTION => {
                let name = [entry.address, entry.address >> u32::BITS];
                let name = name.map(|word| (word as u32).cast_signed());
                Some(soft::Flow::Option(name, entry.length.cast_signed()))
            }
            COMMAND if entry.offset == UNTAKEN => Some(soft::Flow::Untaken),
            _ => None,
        };
        if let Some(flow) = plain {
            return Ok(soft::Call::Flow(slot, flow));
        }
        let bytes = span(entry.address, entry.length as usize);
        // SAFETY: an entry lends all that it points to until it completes
        Ok(unsafe {
            use crate::socket::Addr;
            if is_own {
                let flow = match entry.code {
                    ACCEPT => {
                        use crate::ring::soft::Guest;
                        use libc::socklen_t;
                        let len = at::<socklen_t>(entry.offset).as_mut();
                        let room = len.as_deref().map_or(0, |len| *len as usize);
                        let name = span(entry.address, room).as_mut();
                        soft::Flow::Accept(Guest {
                            into: place(entry.index),
                            name: name.unwrap_or_default(),
                            len,
                        })
                    }
                    CONNECT => {
                        let name = span(entry.address, entry.offset as usize).as_ref();
                        let name = name.unwrap_or_default();
                        if name.iter().all(|&byte| byte == 0) {
                            soft::Flow::Reset
                        } else {
                            soft::Flow::Connect(Addr::lent(name)?)
                        }
                    }
                    RECV => soft::Flow::Recv(bytes.as_mut().unwrap_or_default()),
                    SEND => soft::Flow::Send(bytes.as_ref().unwrap_or_default()),
                    SENDMSG => soft::Flow::Mail(&*at(entry.address)),
                    WRITE => soft::Flow::Write(bytes.as_ref().unwrap_or_default()),
                    code => unknown(code),
                };
                soft::Call::Flow(slot, flow)
            } else {
                use crate::ring::soft::Disk;
                use std::{ffi::CStr, os::fd::BorrowedFd};
                let second = entry.length.cast_signed();
                let disk = match entry.code {
                    CONNECT => {
                        let name = span(entry.address, entry.offset as usize).as_ref();
                        Disk::Connect(Addr::lent(name.unwrap_or_default())?)
                    }
                    FACTS => Disk::Facts(CStr::from_ptr(at(entry.address)), &mut *at(entry.offset)),
                    FOLDER => Disk::Folder(CStr::from_ptr(at(entry.address)), entry.length),
                    FSYNC => Disk::Sync,
                    LINK => {
                        let dir = BorrowedFd::borrow_raw(second);
                        Disk::Link(dir, CStr::from_ptr(at(entry.offset)))
                    }
                    OPEN => Disk::Open(CStr::from_ptr(at(entry.address)), *at(entry.offset)),
                    READ => Disk::Read(bytes.as_mut().unwrap_or_default(), offset(entry.offset)?),
                    RENAME => {
                        use crate::{file::Rename, ring::raw::NEW};
                        let kind = if entry.options & NEW == 0 {
                            Rename::Replace
                        } else {
                            Rename::New
                        };
                        let [old, new] = [entry.address, entry.offset].map(at);
                        let dir = BorrowedFd::borrow_raw(second);
                        Disk::Rename(CStr::from_ptr(old), dir, CStr::from_ptr(new), kind)
                    }
                    UNLINK => Disk::Unlink(CStr::from_ptr(at(entry.address))),
                    WRITE => Disk::Write(bytes.as_ref().unwrap_or_default(), offset(entry.offset)?),
                    code => unknown(code),
                };
                soft::Call::Disk(BorrowedFd::borrow_raw(entry.file), disk)
            }
        })
    }

    /// the flags of a landed buffer, with MORE while the entry stands
    pub const fn advance(&mut self, flags: u32, count: u32) -> u32 {
        let entry = &mut self.0;
        if !entry.is_many() {
            return flags;
        }
        if entry.index != 0 {
            if count >= entry.index {
                return flags;
            }
            entry.index -= count;
        }
        flags | ring::raw::MORE
    }

    /// the return, unless it is a silent success, and the entry if more follows
    pub fn answer(mut self, value: i32, flags: u32) -> (Option<ring::raw::Return>, Option<Self>) {
        use crate::ring::raw::SILENT;
        let ring::raw::Entry {
            word, flags: wish, ..
        } = self.0;
        let is_quiet = wish & SILENT != 0 && value >= 0 && !self.is_short(value as usize);
        let row = ring::raw::Return { word, value, flags };
        (
            (!is_quiet).then_some(row),
            (flags & ring::raw::MORE != 0).then_some(self),
        )
    }

    fn is_short(&mut self, count: usize) -> bool {
        use libc::MSG_WAITALL;
        if self.0.options & MSG_WAITALL.cast_unsigned() == 0 {
            return false;
        }
        let whole = match self.call() {
            Ok(soft::Call::Flow(_, soft::Flow::Send(bytes))) => bytes.len(),
            Ok(soft::Call::Flow(_, soft::Flow::Mail(message))) => message
                .view()
                .map_or(0, |view| view.parts.iter().map(|part| part.len()).sum()),
            _ => 0,
        };
        count < whole
    }
}
