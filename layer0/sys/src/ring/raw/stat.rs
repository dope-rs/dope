/// what `FACTS` writes, a statx
#[repr(C)]
#[derive(Clone, Copy, Debug)]
pub struct Stat {
    head: [u64; 2],
    pub links: u32,
    pub uid: u32,
    pub gid: u32,
    pub mode: u16,
    gap: u16,
    pub inode: u64,
    pub size: u64,
    room: [u64; 8],
    /// since 1970, when its bytes were changed last
    pub second: i64,
    pub nanos: u32,
    more: [u32; 3],
    pub device: [u32; 2],
    rest: [u64; 14],
}

impl Stat {
    pub const BLANK: Self = Self {
        head: [0; 2],
        links: 0,
        uid: 0,
        gid: 0,
        mode: 0,
        gap: 0,
        inode: 0,
        size: 0,
        room: [0; 8],
        second: 0,
        nanos: 0,
        more: [0; 3],
        device: [0; 2],
        rest: [0; 14],
    };
}

impl From<&libc::stat> for Stat {
    fn from(raw: &libc::stat) -> Self {
        use libc::{major, minor};
        Self {
            links: raw.st_nlink as _,
            uid: raw.st_uid,
            gid: raw.st_gid,
            mode: raw.st_mode as _,
            inode: raw.st_ino,
            size: raw.st_size as _,
            second: raw.st_mtime,
            nanos: raw.st_mtime_nsec as _,
            device: [major(raw.st_dev) as _, minor(raw.st_dev) as _],
            ..Self::BLANK
        }
    }
}
