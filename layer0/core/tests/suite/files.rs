use dope_sys::ring;

pub fn check<K: ring::raw::Kernel>() {
    use crate::{
        common::Setup,
        suite::{Rig, fixed},
    };
    use dope_sys::ring::raw::{
        ASYNC, Entry, FSYNC, LINK, NEW, OPEN, POLL, READ, SELF, UNLINK, WRITE,
    };
    use libc::{EEXIST, ELOOP, ENOENT, EXDEV, O_RDONLY, POLLIN};
    use std::{
        ffi::CStr,
        fs::{File, write},
        io::{Read as _, Write as _, pipe},
        os::{fd::AsRawFd as _, unix::fs::symlink},
    };

    let dir = Setup::dir("own");
    let root = File::open(&dir).expect("open test directory");
    let mut rig = Rig::<K>::open();
    let how = [K::STAGE as u64, 0o600, 0u64];
    let open = |name: &CStr, how: &[u64; 3], word| Entry {
        code: OPEN,
        file: root.as_raw_fd(),
        address: name.as_ptr() as u64,
        length: 24,
        offset: how.as_ptr() as u64,
        word,
        ..Entry::new(0, 0)
    };
    rig.push(open(c".", &how, 1));
    let fd = rig.next().1;
    assert!(fd > 0);
    rig.push(Entry {
        code: WRITE,
        flags: ASYNC,
        file: fd,
        address: b"hello".as_ptr() as u64,
        length: 5,
        word: 2,
        ..Entry::new(0, 0)
    });
    assert_eq!(rig.next().1, 5);
    rig.push(Entry {
        code: FSYNC,
        flags: ASYNC,
        file: fd,
        word: 3,
        ..Entry::new(0, 0)
    });
    assert_eq!(rig.next().1, 0);
    let link = |word| Entry {
        code: LINK,
        flags: ASYNC,
        file: fd,
        address: c"".as_ptr() as u64,
        length: root.as_raw_fd() as u32,
        offset: c"a".as_ptr() as u64,
        options: SELF,
        word,
        ..Entry::new(0, 0)
    };
    rig.push(link(4));
    assert_eq!(rig.next().1, 0);
    rig.push(link(5));
    assert_eq!(rig.next().1, -EEXIST);
    write(dir.join("b"), b"kept").expect("create occupied destination");
    for (options, to, code, there) in [
        (NEW, c"b", -EEXIST, &b"kept"[..]),
        (NEW, c"d", 0, b"hello"),
        (0, c"b", 0, b"hello"),
    ] {
        use dope_sys::ring::raw::RENAME;
        use std::fs::read;
        let from = if options == NEW { c"a" } else { c"d" };
        rig.push(Entry {
            code: RENAME,
            file: root.as_raw_fd(),
            address: from.as_ptr() as u64,
            length: root.as_raw_fd() as u32,
            offset: to.as_ptr() as u64,
            options,
            word: 6,
            ..Entry::new(0, 0)
        });
        assert_eq!(rig.next().1, code);
        let name = to.to_str().expect("name");
        assert_eq!(read(dir.join(name)).expect("there"), there);
        assert_eq!(dir.join("a").exists(), code != 0);
    }
    let mut out = [0u8; 8];
    rig.push(Entry {
        code: READ,
        file: fd,
        address: out.as_mut_ptr() as u64,
        length: 8,
        offset: 1,
        word: 7,
        ..Entry::new(0, 0)
    });
    assert_eq!(rig.next().1, 4);
    assert_eq!(&out[..4], b"ello");
    let beneath = [O_RDONLY as u64, 0, 8];
    symlink("/etc", dir.join("out")).expect("link outside directory");
    rig.push(open(c"out/passwd", &beneath, 8));
    assert!([-EXDEV, -ELOOP].contains(&rig.next().1), "it stays beneath");
    rig.push(open(c"none", &beneath, 9));
    assert_eq!(rig.next().1, -ENOENT);
    rig.push(Entry {
        code: UNLINK,
        file: root.as_raw_fd(),
        address: c"b".as_ptr() as u64,
        word: 10,
        ..Entry::new(0, 0)
    });
    assert_eq!(rig.next().1, 0);
    let (mut rx, mut tx) = pipe().expect("open first pipe");
    rig.install::<1>(&rx);
    rig.install::<2>(&tx);
    rig.push(Entry {
        options: POLLIN as u32,
        ..fixed(POLL, 1, 11)
    });
    rig.quiet();
    rig.push(Entry {
        address: b"pipe".as_ptr() as u64,
        length: 4,
        offset: u64::MAX,
        ..fixed(WRITE, 2, 12)
    });
    let mut done = [rig.next().0, rig.next().0];
    done.sort();
    assert_eq!(done, [11, 12]);
    let mut four = [0; 4];
    rx.read_exact(&mut four).expect("read pipe payload");
    assert_eq!(&four, b"pipe");
    tx.write_all(b"!").expect("write marker");
    let (mut rx, tx) = pipe().expect("open second pipe");
    rig.install::<3>(&tx);
    let long = vec![9u8; 300_000];
    rig.push(Entry {
        address: long.as_ptr() as u64,
        length: 300_000,
        offset: u64::MAX,
        ..fixed(WRITE, 3, 13)
    });
    let r = rig.next();
    assert!(r.0 == 13 && (4096..=65_536).contains(&r.1), "{r:?}");
    let mut got = vec![0; r.1 as usize];
    rx.read_exact(&mut got).expect("read partial pipe write");
    assert_eq!(got, long[..got.len()]);
    // SAFETY: the successful open returned this descriptor and all its requests have completed
    unsafe {
        use libc::close;
        close(fd)
    };
}
