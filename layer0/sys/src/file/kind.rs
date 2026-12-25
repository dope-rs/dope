/// what lies under a name
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Kind {
    File,
    Folder,
    Link,
    Pipe,
    Socket,
    /// a device, or what no system of ours has
    Other,
}

impl From<libc::mode_t> for Kind {
    fn from(mode: libc::mode_t) -> Self {
        use libc::{S_IFDIR, S_IFIFO, S_IFLNK, S_IFMT, S_IFREG, S_IFSOCK};
        match mode & S_IFMT {
            S_IFREG => Self::File,
            S_IFDIR => Self::Folder,
            S_IFLNK => Self::Link,
            S_IFIFO => Self::Pipe,
            S_IFSOCK => Self::Socket,
            _ => Self::Other,
        }
    }
}
