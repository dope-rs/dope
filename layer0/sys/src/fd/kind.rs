/// the file type bits of st_mode
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[repr(transparent)]
pub struct Kind(libc::mode_t);

impl Kind {
    pub const FILE: Self = Self(libc::S_IFREG);
    pub const FIFO: Self = Self(libc::S_IFIFO);
    pub const SOCKET: Self = Self(libc::S_IFSOCK);
}

impl From<libc::mode_t> for Kind {
    fn from(mode: libc::mode_t) -> Self {
        use libc::S_IFMT;
        Self(mode & S_IFMT)
    }
}
