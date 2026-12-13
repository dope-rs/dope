use crate::bpf::{KeyError, program, sealed};
use std::{
    iter,
    mem::{size_of, size_of_val},
    num::NonZero,
    os::fd::{AsRawFd, BorrowedFd, OwnedFd, RawFd},
    ptr,
};

use dope_sys::Errno;
use o3::{base::marker::ThreadBound, buffer::write::Output};

const MAP_CREATE: u32 = 0;
const MAP_UPDATE_ELEM: u32 = 2;
const BTF_LOAD: u32 = 18;
const MAP_FREEZE: u32 = 22;

#[repr(C)]
struct Create {
    kind: u32,
    key: u32,
    value: u32,
    entries: u32,
    flags: u32,
    placement: [u32; 7],
    btf: RawFd,
    type_ids: [u32; 2],
}

#[repr(C)]
struct Update {
    map: RawFd,
    pad: u32,
    key: *const u32,
    value: *const u8,
    flags: u64,
}

#[repr(C)]
struct Types {
    data: *const u8,
    log: u64,
    size: u32,
    log_size: u32,
}

const _: () = {
    assert!(size_of::<Create>() == 60);
    assert!(size_of::<Update>() == 32);
    assert!(size_of::<Types>() == 24);
};

impl AsRawFd for Map {
    fn as_raw_fd(&self) -> RawFd {
        self.fd.as_raw_fd()
    }
}

impl Map {
    fn open(
        kind: u32,
        key: u32,
        value: u32,
        entries: u32,
        flags: u32,
        types: (RawFd, u32, u32),
    ) -> Result<Self, Errno> {
        let attr = Create {
            kind,
            key,
            value,
            entries,
            flags,
            placement: [0; 7],
            btf: types.0,
            type_ids: [types.1, types.2],
        };
        // SAFETY: Create ends at btf_value_type_id. No caller-supplied output.
        let fd = unsafe { sealed::create(MAP_CREATE, &attr) }?;
        Ok(Self {
            fd,
            _bound: ThreadBound::NEW,
        })
    }

    pub fn try_lru(
        key: NonZero<u32>,
        value: NonZero<u32>,
        entries: NonZero<u32>,
    ) -> Result<Self, Errno> {
        Self::open(9, key.get(), value.get(), entries.get(), 0, (0, 0, 0))
    }

    pub fn try_per_cpu(value: NonZero<u32>) -> Result<Self, Errno> {
        Self::open(6, 4, value.get(), 1, 0, (0, 0, 0))
    }

    pub fn try_aes<'a>(
        entries: NonZero<u32>,
        keys: impl Iterator<Item = (u8, &'a [u8; 16])>,
    ) -> Result<(Self, i32), KeyError> {
        let [create, release, decrypt] = {
            let lookup = sealed::load(program::LOOKUP.as_flattened(), 31, 0, 1 << 4)
                .map_err(KeyError::Lookup)?;
            let mut ids = [[0; 4]; 3];
            if let Some(code) =
                sealed::run(&lookup, ids.as_flattened_mut()).map_err(KeyError::Lookup)?
            {
                return Err(KeyError::Resolve(code));
            }
            ids.map(i32::from_le_bytes)
        };
        let map = Self::try_keys(entries).map_err(KeyError::KeyMap)?;
        let text = program::install(map.as_raw_fd(), create, release);
        let install =
            sealed::load(text.as_flattened(), 31, 0, 1 << 4).map_err(KeyError::Install)?;
        for (index, key) in keys {
            let mut input = [0; 20];
            input[..16].copy_from_slice(key);
            input[16] = index;
            let result = sealed::run(&install, &mut input);
            Output::wipe(&mut input);
            if let Some(code) = result.map_err(KeyError::Install)? {
                return Err(KeyError::Crypto(code));
            }
        }
        Ok((map, decrypt))
    }

    fn try_keys(entries: NonZero<u32>) -> Result<Self, Errno> {
        let types = Types {
            data: BTF.as_ptr(),
            size: BTF.len() as u32,
            log: 0,
            log_size: 0,
        };
        // SAFETY: The kernel consumes this exact borrowed BTF extent synchronously.
        let btf = unsafe { sealed::create(BTF_LOAD, &types) }?;
        Self::open(2, 4, 8, entries.get(), 0, (btf.as_raw_fd(), 1, 5))
    }

    unsafe fn update(&self, index: u32, value: *const u8) -> Result<(), Errno> {
        let attr = Update {
            map: self.as_raw_fd(),
            pad: 0,
            key: &index,
            value,
            flags: 0,
        };
        // SAFETY: Only array constructors call this, with a u32 index and a
        // live value of the exact size supplied at creation.
        unsafe {
            sealed::status(libc::syscall(
                libc::SYS_bpf,
                MAP_UPDATE_ELEM,
                &attr,
                size_of_val(&attr),
            ))
        }
    }

    pub fn try_constant(value: &[u8]) -> Result<Self, Errno> {
        let map = Self::open(2, 4, sealed::length(value.len())?, 1, 1 << 7, (0, 0, 0))?;
        let fd = map.as_raw_fd();
        // SAFETY: Only entry zero exists. The read-only array has this exact
        // value extent, and freeze consumes only its descriptor.
        unsafe {
            map.update(0, value.as_ptr())?;
            sealed::status(libc::syscall(
                libc::SYS_bpf,
                MAP_FREEZE,
                &fd,
                size_of_val(&fd),
            ))?;
        }
        Ok(map)
    }

    pub fn try_sockets<'a>(
        mut sockets: impl ExactSizeIterator<Item = BorrowedFd<'a>>,
    ) -> Result<(Self, BorrowedFd<'a>), Errno> {
        let count = sealed::length(sockets.len())?;
        let first = sockets.next().ok_or(Errno::INVALID_ARGUMENT)?;
        let map = Self::open(20, 4, 4, count, 0, (0, 0, 0))?;
        for (index, socket) in (0_u32..).zip(iter::once(first).chain(sockets)) {
            let fd = socket.as_raw_fd();
            // SAFETY: The socket array takes a four-byte descriptor and holds a
            // kernel reference to the socket. No userspace borrow escapes.
            unsafe { map.update(index, ptr::from_ref(&fd).cast()) }?;
        }
        Ok((map, first))
    }
}
pub struct Map {
    fd: OwnedFd,
    _bound: ThreadBound,
}

const NAMES: &[u8] = b"\0u32\0bpf_crypto_ctx\0kptr\0slot\0ctx\0";
const BTF: &[u8] = &{
    let types: [u32; 19] = [
        1,
        1 << 24,
        4,
        32,
        5,
        4 << 24,
        0,
        20,
        18 << 24,
        2,
        0,
        2 << 24,
        3,
        25,
        (4 << 24) | 1,
        8,
        30,
        4,
        0,
    ];
    let size = size_of_val(&types);
    let header = [0x1eb9f, 24, 0, size as u32, size as u32, NAMES.len() as u32];
    let mut data = [0; 24 + 19 * 4 + NAMES.len()];
    let (mut head, names) = data.split_at_mut(24 + size);
    names.copy_from_slice(NAMES);
    let mut i = 0;
    while i < header.len() + types.len() {
        let value = if i < header.len() {
            header[i]
        } else {
            types[i - header.len()]
        };
        let (word, tail) = head.split_at_mut(4);
        word.copy_from_slice(&value.to_le_bytes());
        head = tail;
        i += 1;
    }
    data
};
