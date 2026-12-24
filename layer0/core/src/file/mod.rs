use dope_sys::file;
use std::{fs, io, os::fd};

pub mod path;
mod sealed;

pub use sealed::{
    job::{Append, Job, Read, Sync, Write},
    name::{Folder, Link, Open, Rename, Unlink},
};

/// how a file is opened, laid out as `openat2` reads it
#[derive(Clone, Copy)]
#[repr(C)]
pub struct How {
    pub flags: u64,
    pub mode: u64,
    pub resolve: u64,
}

impl How {
    pub const READ: Self = Self::new(file::READ, 0);
    pub const DIR: Self = Self::new(file::DIR, 0);

    pub const fn new(flags: i32, mode: u32) -> Self {
        use dope_sys::file::CLOEXEC;
        Self {
            flags: (flags | CLOEXEC).cast_unsigned() as u64,
            mode: mode as u64,
            resolve: 0,
        }
    }

    pub const fn stage(mode: u32) -> Self {
        use dope_sys::ring::raw::Kernel;
        use native::Engine;
        Self::new(Engine::STAGE, mode)
    }

    pub const fn beneath(self) -> Self {
        use dope_sys::ring::raw::BENEATH;
        Self {
            resolve: BENEATH,
            ..self
        }
    }

    /// follows links, except absolute ones and those that lead out of the directory
    pub const fn within(self) -> Self {
        use dope_sys::ring::raw::WITHIN;
        Self {
            resolve: WITHIN,
            ..self
        }
    }
}

/// an open file that jobs may share
pub struct File(fs::File);

impl File {
    /// the metadata of the open file
    ///
    /// ```
    /// # fn main() -> std::io::Result<()> {
    /// let file = dope::file::File::from(std::fs::File::open("Cargo.toml")?);
    /// assert!(file.facts()?.is_file());
    /// # Ok(())
    /// # }
    /// ```
    pub fn facts(&self) -> io::Result<fs::Metadata> {
        self.0.metadata()
    }
}

impl From<fd::OwnedFd> for File {
    fn from(file: fd::OwnedFd) -> Self {
        Self(file.into())
    }
}

impl From<fs::File> for File {
    fn from(file: fs::File) -> Self {
        Self(file)
    }
}

impl fd::AsFd for File {
    fn as_fd(&self) -> fd::BorrowedFd<'_> {
        self.0.as_fd()
    }
}

impl Drop for File {
    fn drop(&mut self) {
        use native::Host;
        use std::os::fd::AsFd;
        Host::abandon(self.0.as_fd());
    }
}
