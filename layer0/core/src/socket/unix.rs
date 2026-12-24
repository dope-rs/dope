use crate::socket::{self, install, option};
use dope_sys::socket::addr;
use std::{
    fs, io,
    os::{
        fd::{self, AsFd as _},
        unix,
    },
};

/// a Unix socket path that fits this system's address
#[derive(Clone, Copy, PartialEq, Eq)]
pub struct Unix(pub(crate) addr::Unix);

impl Unix {
    pub fn as_path(&self) -> &std::path::Path {
        use dope_sys::socket::addr::HEADER;
        use std::{ffi::OsStr, os::unix::ffi::OsStrExt as _};
        let name = match &self.0.as_addr().as_bytes()[HEADER..] {
            [path @ .., 0] => path,
            path => path,
        };
        std::path::Path::new(OsStr::from_bytes(name))
    }

    /// listens here alone, after removing a dead server's socket
    pub fn open(
        &self,
        depth: socket::Backlog,
        options: &option::Set,
    ) -> Result<fd::OwnedFd, install::Error> {
        use crate::socket::Patience;
        let patience = Patience::new();
        loop {
            match self.stand(depth, options) {
                Ok(file) => return Ok(file),
                Err(cause) => patience.wait(cause)?,
            }
        }
    }

    /// removes the socket file unless somebody listens there; other files stay
    pub fn clear(&self) -> Result<(), install::Error> {
        let _folder = self.lock();
        match self.ask() {
            Ok(()) => self.remove(),
            Err(install::Error::File | install::Error::Bind(addr::Bind::Taken)) => Ok(()),
            Err(cause) => Err(cause),
        }
    }

    fn stand(
        &self,
        depth: socket::Backlog,
        options: &option::Set,
    ) -> Result<fd::OwnedFd, install::Error> {
        // held until it listens: a socket that is only bound refuses like a dead one
        let folder = self.lock();
        let file = match self.bind() {
            Err(install::Error::Bind(addr::Bind::Taken)) => {
                self.ask()?;
                if folder.is_none() {
                    return Err(install::Error::Left);
                }
                self.remove()?;
                self.bind()?
            }
            bound => bound?,
        };
        depth.listen(file.as_fd(), options)?;
        Ok(file)
    }

    fn bind(&self) -> Result<fd::OwnedFd, install::Error> {
        use crate::socket::bind;
        let file = stream()?;
        bind(file.as_fd(), self.0.as_addr())?;
        Ok(file)
    }

    /// an exclusive lock on the folder, if it can be had
    fn lock(&self) -> Option<fs::File> {
        use std::time::{Duration, Instant};
        const LIMIT: Duration = Duration::from_secs(1);
        let folder = match self.as_path().parent() {
            Some(folder) if !folder.as_os_str().is_empty() => folder,
            _ => std::path::Path::new("."),
        };
        let folder = fs::File::open(folder).ok()?;
        let begin = Instant::now();
        loop {
            use std::fs::TryLockError;
            match folder.try_lock() {
                Ok(()) => return Some(folder),
                Err(TryLockError::WouldBlock) if begin.elapsed() < LIMIT => {
                    use std::thread::sleep;
                    sleep(Duration::from_millis(1));
                }
                Err(_other) => return None,
            }
        }
    }

    /// a connection to whoever listens here; one that would have to wait is refused
    pub fn dial(&self) -> io::Result<fd::OwnedFd> {
        use std::os::unix::net::UnixStream;
        let file = stream().map_err(io::Error::other)?;
        dope_sys::Nonblock::set(file.as_fd())?;
        self.0.as_addr().connect(file.as_fd())?;
        // a ring waits by itself where a file may block
        let peer = UnixStream::from(file);
        peer.set_nonblocking(false)?;
        Ok(peer.into())
    }

    /// whether the path is free or holds a socket nobody listens on
    fn ask(&self) -> Result<(), install::Error> {
        use dope_sys::socket::Connect;
        use std::os::unix::fs::FileTypeExt as _;
        match self.as_path().symlink_metadata() {
            Ok(info) if !info.file_type().is_socket() => return Err(install::Error::File),
            Err(cause) if cause.kind() != io::ErrorKind::NotFound => return Err(refused(cause)),
            _ => {}
        }
        let peer = stream()?;
        // a full backlog would block the connect
        dope_sys::Nonblock::set(peer.as_fd())
            .map_err(|cause| install::Error::Bind(cause.into()))?;
        let answer = self.0.as_addr().connect(peer.as_fd());
        match answer.map_err(Connect::from) {
            Err(Connect::Refused(_) | Connect::Missing(_)) => Ok(()),
            Err(Connect::Failed(cause)) if addr::Bind::from(cause) == addr::Bind::Denied => {
                Err(install::Error::Bind(addr::Bind::Denied))
            }
            _ => Err(install::Error::Bind(addr::Bind::Taken)),
        }
    }

    fn remove(&self) -> Result<(), install::Error> {
        use std::fs::remove_file;
        match remove_file(self.as_path()) {
            Err(cause) if cause.kind() != io::ErrorKind::NotFound => Err(refused(cause)),
            _ => Ok(()),
        }
    }
}

fn stream() -> Result<fd::OwnedFd, install::Error> {
    use crate::socket::open;
    use dope_sys::socket::{Domain, Kind};
    open(Domain::Unix, Kind::Stream)
}

fn refused(cause: io::Error) -> install::Error {
    use dope_sys::kernel::Error;
    install::Error::Bind(Error::from(cause).into())
}

impl TryFrom<&std::path::Path> for Unix {
    type Error = addr::Path;

    fn try_from(path: &std::path::Path) -> Result<Self, Self::Error> {
        use native::Host;
        let bytes = unix::ffi::OsStrExt::as_bytes(path.as_os_str());
        addr::Unix::native::<{ <Host as addr::Source>::NUL }>(bytes).map(Self)
    }
}
