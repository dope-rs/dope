mod error;
pub(super) mod ffi;

use std::{mem, num::NonZeroU8, ops::ControlFlow, os::unix, path::Path};

pub use error::Error;
use o3::{
    alloc::{self, VecExt as _},
    mem::{Rejected, rc},
};

use crate::io::fs::{self, metadata::Metadata, open};

const MAX_COMPONENT_BYTES: usize = 255;
const _: () = assert!(MAX_COMPONENT_BYTES == u8::MAX as usize);

#[derive(Clone, Copy)]
pub struct Component<'a> {
    bytes: &'a [u8],
}

pub struct Owned {
    pub(super) bytes: Box<std::ffi::CStr>,
}

#[derive(Debug)]
pub struct Relative<T> {
    bytes: T,
    leaf_len: NonZeroU8,
}

pub trait Name: AsRef<[u8]> + Sized {
    fn try_join(&mut self, suffix: &[u8]) -> Result<Vec<u8>, alloc::Error>;
    fn restore(self, joined: Vec<u8>, len: usize) -> Self;
}

impl Name for &[u8] {
    fn try_join(&mut self, suffix: &[u8]) -> Result<Vec<u8>, alloc::Error> {
        ffi::copy_bytes(self, suffix)
    }

    fn restore(self, _: Vec<u8>, _: usize) -> Self {
        self
    }
}

impl Name for Vec<u8> {
    fn try_join(&mut self, suffix: &[u8]) -> Result<Vec<u8>, alloc::Error> {
        self.try_grow(suffix.len() + 1)?;
        self.extend_from_slice(suffix);
        self.push(0);
        Ok(mem::take(self))
    }

    fn restore(self, mut joined: Vec<u8>, len: usize) -> Self {
        joined.truncate(len);
        joined
    }
}

pub struct Confined {
    pub(super) directory: fs::Dir,
    pub(super) path: Owned,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ConfineError {
    Allocation(alloc::Error),
    Retain(rc::Error),
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ConcatError {
    Length { length: usize, limit: usize },
    Allocation(alloc::Error),
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum RelativeOpenError {
    Length { length: usize, limit: usize },
    Allocation(alloc::Error),
    Retain(rc::Error),
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum CopyError {
    Nul { position: usize },
    Allocation(alloc::Error),
}

/// Fallible copying of a Unix path into an owned C string.
pub trait CStrExt: Sized {
    fn try_copy(path: &Path) -> Result<Self, CopyError>;
}

impl CStrExt for Box<std::ffi::CStr> {
    fn try_copy(path: &Path) -> Result<Self, CopyError> {
        let bytes = unix::ffi::OsStrExt::as_bytes(path.as_os_str());
        if let Ok(prefix) = std::ffi::CStr::from_bytes_until_nul(bytes) {
            return Err(CopyError::Nul {
                position: prefix.to_bytes().len(),
            });
        }
        ffi::copy(bytes, &[]).map_err(CopyError::Allocation)
    }
}

#[derive(Clone, Copy)]
pub struct Entry<'a> {
    directory: &'a fs::Dir,
    name: &'a Owned,
}

#[derive(Clone, Copy)]
pub struct Rename<'a> {
    directory: &'a fs::Dir,
    old: &'a Owned,
    new: &'a Owned,
}

impl<'a> Component<'a> {
    pub(super) const fn as_bytes(&self) -> &'a [u8] {
        self.bytes
    }

    pub fn parse_os(value: &'a std::ffi::OsStr) -> Result<Self, Error> {
        Self::parse_bytes(unix::ffi::OsStrExt::as_bytes(value))
    }

    pub const fn parse_bytes(bytes: &'a [u8]) -> Result<Self, Error> {
        if let Some(offset) = position(bytes, b'/') {
            return Err(Error::Nested { offset });
        }
        if let Some(position) = position(bytes, 0) {
            return Err(Error::Nul { position });
        }
        match component_len(bytes, 0) {
            Ok(_) => Ok(Self { bytes }),
            Err(cause) => Err(cause),
        }
    }

    pub fn try_to_owned(self) -> Result<Owned, alloc::Error> {
        let bytes = ffi::copy(self.bytes, &[])?;
        Ok(Owned { bytes })
    }

    pub fn try_concat(self, suffix: Component<'_>) -> Result<Owned, ConcatError> {
        let bytes = ffi::concat(self, suffix)?;
        Ok(Owned { bytes })
    }
}

const fn position(bytes: &[u8], needle: u8) -> Option<usize> {
    let mut index = 0;
    while index < bytes.len() {
        if bytes[index] == needle {
            return Some(index);
        }
        index += 1;
    }
    None
}

const fn component_len(bytes: &[u8], offset: usize) -> Result<NonZeroU8, Error> {
    match bytes {
        [b'.'] => Err(Error::NoComponent { length: 1 }),
        [b'.', b'.'] => Err(Error::Parent { offset }),
        _ if bytes.len() > MAX_COMPONENT_BYTES => Err(Error::Component {
            offset,
            length: bytes.len(),
            limit: MAX_COMPONENT_BYTES,
        }),
        _ => match NonZeroU8::new(bytes.len() as u8) {
            Some(len) => Ok(len),
            None => Err(Error::Empty),
        },
    }
}

impl<'a> Relative<&'a [u8]> {
    pub fn parse(bytes: &'a [u8]) -> Result<Self, Error> {
        Ok(Self {
            leaf_len: validate(bytes, 0)?,
            bytes,
        })
    }

    /// Returns the first `STOP` byte before reporting path validation errors.
    pub fn parse_until<const STOP: u8>(bytes: &'a [u8]) -> ControlFlow<usize, Result<Self, Error>> {
        let leaf_len = match bytes
            .iter()
            .position(|&byte| matches!(byte, b'/' | 0) || byte == STOP)
        {
            None => component_len(bytes, 0),
            Some(end) => {
                let sep = bytes[end];
                if sep == STOP {
                    return ControlFlow::Break(end);
                }
                let start = end + 1;
                if let Some(next) = bytes[start..].iter().position(|&byte| byte == STOP) {
                    return ControlFlow::Break(start + next);
                }
                if sep == 0 {
                    return ControlFlow::Continue(Err(Error::Nul { position: end }));
                }
                if let Err(cause) = component_len(&bytes[..end], 0) {
                    return ControlFlow::Continue(Err(cause));
                }
                validate(bytes, start)
            }
        };
        ControlFlow::Continue(leaf_len.map(|leaf_len| Self { bytes, leaf_len }))
    }

    pub fn leaf(&self) -> &'a [u8] {
        leaf(self.bytes, self.leaf_len)
    }
}

impl Relative<Vec<u8>> {
    pub fn parse_owned(bytes: Vec<u8>) -> Result<Self, Error> {
        Ok(Self {
            leaf_len: validate(&bytes, 0)?,
            bytes,
        })
    }

    pub fn leaf(&self) -> &[u8] {
        leaf(&self.bytes, self.leaf_len)
    }
}

fn leaf(bytes: &[u8], len: NonZeroU8) -> &[u8] {
    &bytes[bytes.len() - usize::from(len.get())..]
}

fn validate(bytes: &[u8], mut offset: usize) -> Result<NonZeroU8, Error> {
    for part in bytes[offset..].split_inclusive(|b| matches!(b, b'/' | 0)) {
        match part.split_last() {
            Some((&0, prefix)) => {
                return Err(Error::Nul {
                    position: offset + prefix.len(),
                });
            }
            Some((&b'/', name)) => {
                component_len(name, offset)?;
                offset += part.len();
            }
            _ => return component_len(part, offset),
        }
    }
    Err(Error::Empty)
}

impl<T: Name> Relative<T> {
    pub fn open(
        self,
        dir: &fs::Dir,
        suffix: Option<Component<'_>>,
        options: open::Options,
    ) -> Result<fs::raw::OpenRequest, Rejected<Self, RelativeOpenError>> {
        ffi::open(self, dir, suffix, options)
    }
}

impl Owned {
    pub(super) fn into_vec(self) -> Vec<u8> {
        std::ffi::CString::from(self.bytes).into_bytes_with_nul()
    }

    pub(crate) fn as_c_str(&self) -> &std::ffi::CStr {
        &self.bytes
    }
}

impl Confined {
    pub(in crate::io::fs) fn new(dir: fs::Dir, path: Owned) -> Self {
        Self {
            directory: dir,
            path,
        }
    }

    pub fn into_owned(self) -> Owned {
        self.path
    }
}

impl<'a> Entry<'a> {
    pub(in crate::io::fs) fn new(dir: &'a fs::Dir, name: &'a Owned) -> Self {
        Self {
            directory: dir,
            name,
        }
    }

    pub(crate) fn directory(self) -> &'a fs::Dir {
        self.directory
    }

    pub(crate) fn name(self) -> &'a std::ffi::CStr {
        self.name.as_c_str()
    }

    /// Reads this entry's metadata synchronously without following a final symlink.
    pub fn metadata(self) -> Result<Metadata, crate::Errno> {
        use std::os::fd::AsFd as _;

        use dope_sys::io::file::File as _;

        crate::Backend::metadata_at(Some(self.directory.as_fd()), self.name.as_c_str())
            .map(Metadata::new)
    }
}

impl<'a> Rename<'a> {
    pub(in crate::io::fs) fn new(dir: &'a fs::Dir, old: &'a Owned, new: &'a Owned) -> Self {
        Self {
            directory: dir,
            old,
            new,
        }
    }

    pub(crate) fn directory(self) -> &'a fs::Dir {
        self.directory
    }

    pub(crate) fn old(self) -> &'a std::ffi::CStr {
        self.old.as_c_str()
    }

    pub(crate) fn new_name(self) -> &'a std::ffi::CStr {
        self.new.as_c_str()
    }
}

const _: () = {
    assert!(std::mem::size_of::<Owned>() == 2 * std::mem::size_of::<usize>());
    assert!(std::mem::size_of::<Confined>() == 3 * std::mem::size_of::<usize>());
    assert!(std::mem::size_of::<Entry<'_>>() == 2 * std::mem::size_of::<usize>());
    assert!(std::mem::size_of::<Rename<'_>>() == 3 * std::mem::size_of::<usize>());
};
