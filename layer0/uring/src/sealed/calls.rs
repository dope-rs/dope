use dope_sys::{kernel, ring};
use linux_raw_sys::io_uring;
use std::os::fd::{self, AsRawFd as _};

pub(super) const PLAIN: u32 =
    io_uring::IORING_ENTER_GETEVENTS | io_uring::IORING_ENTER_REGISTERED_RING;
pub(super) const TIMED: u32 = io_uring::IORING_ENTER_EXT_ARG | io_uring::IORING_ENTER_ABS_TIMER;
const SETUP: u32 = io_uring::IORING_SETUP_CQSIZE
    | io_uring::IORING_SETUP_NO_MMAP
    | io_uring::IORING_SETUP_NO_SQARRAY
    | io_uring::IORING_SETUP_SINGLE_ISSUER
    | io_uring::IORING_SETUP_SUBMIT_ALL;
/// flags of a ring whose work runs on the thread that enters it
const OWN: u32 = io_uring::IORING_SETUP_DEFER_TASKRUN | io_uring::IORING_SETUP_TASKRUN_FLAG;

const _: () = {
    use dope_sys::ring::{
        WORDS,
        raw::{
            ACCEPT, ASYNC, BASIC, BENEATH, BUFFER, CANCEL, CLOSE, CONNECT, Cell, Entry, FACTS,
            FIRST, FOLDER, FSYNC, LENT, LINK, LINKS, MANY, MORE, NEW, OPEN, POLL, READ, RECV,
            RECVMSG, RENAME, Return, SELECT, SELF, SEND, SENDMSG, SHUTDOWN, SILENT, Stat, TABLE,
            UNLINK, WITHIN, WRITE,
        },
    };
    use libc::{
        AT_EMPTY_PATH, AT_SYMLINK_NOFOLLOW, RENAME_NOREPLACE, RESOLVE_BENEATH,
        RESOLVE_NO_MAGICLINKS, RESOLVE_NO_SYMLINKS, STATX_BASIC_STATS, statx,
    };
    use linux_raw_sys::io_uring::{
        IORING_CQE_BUFFER_SHIFT, IORING_CQE_F_BUFFER, IORING_CQE_F_MORE, IORING_RECV_MULTISHOT,
        IORING_RECVSEND_POLL_FIRST, io_uring_buf, io_uring_cqe, io_uring_op, io_uring_recvmsg_out,
        io_uring_sqe, io_uring_sqe_flags_bit,
    };
    use std::mem::offset_of;
    assert!(offset_of!(Entry, flags) == offset_of!(io_uring_sqe, flags));
    assert!(offset_of!(Entry, priority) == offset_of!(io_uring_sqe, ioprio));
    assert!(offset_of!(Entry, file) == offset_of!(io_uring_sqe, fd));
    assert!(offset_of!(Entry, length) == offset_of!(io_uring_sqe, len));
    assert!(offset_of!(Entry, word) == offset_of!(io_uring_sqe, user_data));
    assert!(size_of::<Cell>() == size_of::<io_uring_sqe>());
    assert!(size_of::<Return>() == size_of::<io_uring_cqe>());
    assert!(offset_of!(Return, word) == offset_of!(io_uring_cqe, user_data));
    assert!(offset_of!(Return, value) == offset_of!(io_uring_cqe, res));
    assert!(offset_of!(Return, flags) == offset_of!(io_uring_cqe, flags));
    assert!(size_of::<ring::raw::Buf>() == size_of::<io_uring_buf>());
    assert!(offset_of!(ring::raw::Buf, id) == offset_of!(io_uring_buf, bid));
    assert!(offset_of!(ring::raw::Buf, tail) == offset_of!(io_uring_buf, resv));
    assert!(WORDS == size_of::<io_uring_recvmsg_out>());
    assert!(size_of::<Stat>() == size_of::<statx>());
    assert!(offset_of!(Stat, links) == offset_of!(statx, stx_nlink));
    assert!(offset_of!(Stat, uid) == offset_of!(statx, stx_uid));
    assert!(offset_of!(Stat, gid) == offset_of!(statx, stx_gid));
    assert!(offset_of!(Stat, mode) == offset_of!(statx, stx_mode));
    assert!(offset_of!(Stat, inode) == offset_of!(statx, stx_ino));
    assert!(offset_of!(Stat, size) == offset_of!(statx, stx_size));
    assert!(offset_of!(Stat, second) == offset_of!(statx, stx_mtime));
    assert!(offset_of!(Stat, nanos) == offset_of!(statx, stx_mtime.tv_nsec));
    assert!(offset_of!(Stat, device) == offset_of!(statx, stx_dev_major));

    assert!(FSYNC as u32 == io_uring_op::IORING_OP_FSYNC as u32);
    assert!(POLL as u32 == io_uring_op::IORING_OP_POLL_ADD as u32);
    assert!(SENDMSG as u32 == io_uring_op::IORING_OP_SENDMSG as u32);
    assert!(RECVMSG as u32 == io_uring_op::IORING_OP_RECVMSG as u32);
    assert!(ACCEPT as u32 == io_uring_op::IORING_OP_ACCEPT as u32);
    assert!(CANCEL as u32 == io_uring_op::IORING_OP_ASYNC_CANCEL as u32);
    assert!(CONNECT as u32 == io_uring_op::IORING_OP_CONNECT as u32);
    assert!(CLOSE as u32 == io_uring_op::IORING_OP_CLOSE as u32);
    assert!(FACTS as u32 == io_uring_op::IORING_OP_STATX as u32);
    assert!(READ as u32 == io_uring_op::IORING_OP_READ as u32);
    assert!(WRITE as u32 == io_uring_op::IORING_OP_WRITE as u32);
    assert!(SEND as u32 == io_uring_op::IORING_OP_SEND as u32);
    assert!(RECV as u32 == io_uring_op::IORING_OP_RECV as u32);
    assert!(OPEN as u32 == io_uring_op::IORING_OP_OPENAT2 as u32);
    assert!(SHUTDOWN as u32 == io_uring_op::IORING_OP_SHUTDOWN as u32);
    assert!(RENAME as u32 == io_uring_op::IORING_OP_RENAMEAT as u32);
    assert!(UNLINK as u32 == io_uring_op::IORING_OP_UNLINKAT as u32);
    assert!(FOLDER as u32 == io_uring_op::IORING_OP_MKDIRAT as u32);
    assert!(LINK as u32 == io_uring_op::IORING_OP_LINKAT as u32);

    assert!(TABLE as u32 == 1 << io_uring_sqe_flags_bit::IOSQE_FIXED_FILE_BIT as u32);
    assert!(ASYNC as u32 == 1 << io_uring_sqe_flags_bit::IOSQE_ASYNC_BIT as u32);
    assert!(SELECT as u32 == 1 << io_uring_sqe_flags_bit::IOSQE_BUFFER_SELECT_BIT as u32);
    assert!(SILENT as u32 == 1 << io_uring_sqe_flags_bit::IOSQE_CQE_SKIP_SUCCESS_BIT as u32);
    assert!(FIRST as u32 == IORING_RECVSEND_POLL_FIRST);
    assert!(MANY as u32 == IORING_RECV_MULTISHOT);
    assert!(SELF == AT_EMPTY_PATH.cast_unsigned());
    assert!(NEW == RENAME_NOREPLACE);
    assert!(BASIC == STATX_BASIC_STATS && LINKS == AT_SYMLINK_NOFOLLOW.cast_unsigned());
    assert!(BENEATH == RESOLVE_NO_SYMLINKS | RESOLVE_BENEATH);
    assert!(WITHIN == RESOLVE_NO_MAGICLINKS | RESOLVE_BENEATH);
    assert!(BUFFER == IORING_CQE_F_BUFFER);
    assert!(MORE == IORING_CQE_F_MORE);
    assert!(u16::BITS == IORING_CQE_BUFFER_SHIFT);
    assert!(LENT == 1 << (io_uring::__u64::BITS - u8::BITS - 1));
};

/// a registration and its record
pub(super) enum Order<'a> {
    Files(&'a mut io_uring::io_uring_rsrc_register),
    File(&'a mut io_uring::io_uring_rsrc_update),
    Own(&'a mut io_uring::io_uring_rsrc_update),
    Leave(&'a mut io_uring::io_uring_rsrc_update),
    Cancel(&'a mut io_uring::io_uring_sync_cancel_reg),
    Empty,
}

impl Order<'_> {
    fn parts(self) -> (io_uring::io_uring_register_op, *mut libc::c_void, u32) {
        use linux_raw_sys::io_uring::io_uring_register_op;
        use std::ptr::{from_mut, null_mut};
        match self {
            Self::Files(record) => (
                io_uring_register_op::IORING_REGISTER_FILES2,
                from_mut(record).cast(),
                size_of::<io_uring::io_uring_rsrc_register>() as u32,
            ),
            Self::File(record) => (
                io_uring_register_op::IORING_REGISTER_FILES_UPDATE,
                from_mut(record).cast(),
                1,
            ),
            Self::Own(record) => (
                io_uring_register_op::IORING_REGISTER_RING_FDS,
                from_mut(record).cast(),
                1,
            ),
            Self::Leave(record) => (
                io_uring_register_op::IORING_UNREGISTER_RING_FDS,
                from_mut(record).cast(),
                1,
            ),
            Self::Cancel(record) => (
                io_uring_register_op::IORING_REGISTER_SYNC_CANCEL,
                from_mut(record).cast(),
                1,
            ),
            Self::Empty => (io_uring_register_op::IORING_UNREGISTER_FILES, null_mut(), 0),
        }
    }
}

pub(super) fn register(
    file: &fd::OwnedFd,
    order: Order<'_>,
) -> Result<libc::c_long, kernel::Error> {
    use libc::SYS_io_uring_register;
    let (op, record, count) = order.parts();
    // SAFETY: the order's record lives through the call and fits its operation
    let raw = unsafe {
        libc::syscall(
            SYS_io_uring_register,
            file.as_raw_fd(),
            op as u32,
            record,
            count,
        )
    };
    if raw < 0 {
        Err(kernel::raw::Native::last())
    } else {
        Ok(raw)
    }
}

/// registers zeroed rows as a buffer ring; they must outlive the ring
pub(super) fn provide(
    file: &fd::OwnedFd,
    group: u16,
    count: ring::Depth,
) -> Result<ring::raw::Memory, kernel::Error> {
    use libc::SYS_io_uring_register;
    use linux_raw_sys::io_uring::{io_uring_buf_reg, io_uring_register_op};
    let rows = ring::raw::Memory::reserve(count.bytes::<ring::raw::Buf>())?;
    let record = io_uring_buf_reg {
        ring_addr: address(rows.base().as_ptr()),
        ring_entries: count.get().get(),
        bgid: group,
        flags: 0,
        resv: [0; 3],
    };
    let op = io_uring_register_op::IORING_REGISTER_PBUF_RING as u32;
    // SAFETY: the record lives through the call and names a zeroed mapping of so many rows
    let raw = unsafe { libc::syscall(SYS_io_uring_register, file.as_raw_fd(), op, &record, 1) };
    kernel::raw::Native::zero(raw)?;
    Ok(rows)
}

pub(super) fn enter(
    file: u32,
    [count, wait]: [u32; 2],
    flags: u32,
    due: Option<&io_uring::io_uring_getevents_arg>,
) -> Result<u32, kernel::Error> {
    use libc::SYS_io_uring_enter;
    use std::ptr::{from_ref, null};
    const SIZE: usize = size_of::<io_uring::io_uring_getevents_arg>();
    let due = due.map_or(null(), from_ref);
    let [count, wait, flags] = [count, wait, flags].map(i64::from);
    // SAFETY: the time lives through the call, and entries lend what they point to
    let raw = unsafe { libc::syscall(SYS_io_uring_enter, file, count, wait, flags, due, SIZE) };
    match u32::try_from(raw) {
        Ok(taken) => Ok(taken),
        Err(_minus) => Err(kernel::raw::Native::last()),
    }
}

pub(super) const fn update(offset: u32, data: u64) -> io_uring::io_uring_rsrc_update {
    io_uring::io_uring_rsrc_update {
        offset,
        resv: 0,
        data,
    }
}

pub(super) fn address<T>(record: *const T) -> u64 {
    record.expose_provenance() as u64
}

/// `way`: setup flags, CPU and idle milliseconds of the kernel thread; unused with `HERE`
pub(super) fn setup<const HERE: bool>(
    plan: &ring::Plan,
    way: [u32; 3],
    cells: &ring::raw::Memory,
    rows: &ring::raw::Memory,
) -> Result<(fd::OwnedFd, io_uring::io_uring_params), ring::Refuse> {
    use linux_raw_sys::io_uring::{io_cqring_offsets, io_sqring_offsets};
    let [flags, cpu, idle] = if HERE { [OWN, 0, 0] } else { way };
    let mut params = io_uring::io_uring_params {
        sq_entries: 0,
        cq_entries: plan.returns.get().get(),
        flags: SETUP | flags,
        sq_thread_cpu: cpu,
        sq_thread_idle: idle,
        features: 0,
        wq_fd: 0,
        resv: [0; 3],
        sq_off: io_sqring_offsets {
            head: 0,
            tail: 0,
            ring_mask: 0,
            ring_entries: 0,
            flags: 0,
            dropped: 0,
            array: 0,
            resv1: 0,
            user_addr: address(cells.base().as_ptr()),
        },
        cq_off: io_cqring_offsets {
            head: 0,
            tail: 0,
            ring_mask: 0,
            ring_entries: 0,
            overflow: 0,
            cqes: 0,
            flags: 0,
            resv1: 0,
            user_addr: address(rows.base().as_ptr()),
        },
    };
    let entries = plan.entries.get().get();
    // SAFETY: the record and both mappings live through the call, and the result is a fresh descriptor
    let file = unsafe {
        use libc::SYS_io_uring_setup;
        kernel::raw::Native::owned(libc::syscall(SYS_io_uring_setup, entries, &mut params))
    };
    match file {
        Ok(file) => Ok((file, params)),
        Err(kernel::Error::EPERM | kernel::Error::ENOSYS) => Err(ring::Refuse::Barred),
        Err(kernel::Error::ENOMEM) => Err(ring::Refuse::Locked),
        // without `HERE`, EINVAL may also mean a CPU that does not exist
        Err(kernel::Error::EINVAL) if HERE => Err(ring::Refuse::Old),
        Err(cause) => Err(ring::Refuse::Failed(cause)),
    }
}

pub(super) fn table(file: &fd::OwnedFd, plan: &ring::Plan) -> Result<(), ring::Refuse> {
    use linux_raw_sys::io_uring::IORING_RSRC_REGISTER_SPARSE;
    let mut sparse = io_uring::io_uring_rsrc_register {
        nr: plan.files.get(),
        flags: IORING_RSRC_REGISTER_SPARSE,
        resv2: 0,
        data: 0,
        tags: 0,
    };
    match register(file, Order::Files(&mut sparse)) {
        Ok(_) => Ok(()),
        Err(cause) => Err(ring::Refuse::Files(cause)),
    }
}

pub(super) fn cancel(file: &fd::OwnedFd, code: u8) -> Result<libc::c_long, kernel::Error> {
    use linux_raw_sys::io_uring::{__kernel_timespec, IORING_ASYNC_CANCEL_OP};
    let mut one = io_uring::io_uring_sync_cancel_reg {
        addr: 0,
        fd: 0,
        flags: IORING_ASYNC_CANCEL_OP,
        timeout: __kernel_timespec {
            tv_sec: 0,
            tv_nsec: 0,
        },
        opcode: code,
        pad: [0; 7],
        pad2: [0; 3],
    };
    register(file, Order::Cancel(&mut one))
}

/// frees the ring's place in the thread's table of registered rings
#[inline]
pub(super) fn leave(file: &fd::OwnedFd, index: u32) {
    let done = register(file, Order::Leave(&mut update(index, 0)));
    if !matches!(done, Ok(1)) {
        kernel::raw::Native::invalid(format_args!("ring end {done:?}"));
    }
}

pub(super) fn give(file: &fd::OwnedFd, index: u32) {
    let files = loop {
        match register(file, Order::Empty) {
            Err(kernel::Error::EINTR) => {}
            files => break files,
        }
    };
    let done = (files, register(file, Order::Leave(&mut update(index, 0))));
    if !matches!(done, (Ok(0), Ok(1))) {
        kernel::raw::Native::invalid(format_args!("ring end {done:?}"));
    }
}

pub(super) fn index(file: &fd::OwnedFd) -> Result<u32, ring::Refuse> {
    let mut own = update(u32::MAX, file.as_raw_fd() as u64);
    match register(file, Order::Own(&mut own)) {
        Ok(_) => Ok(own.offset),
        Err(cause) => Err(ring::Refuse::Failed(cause)),
    }
}
