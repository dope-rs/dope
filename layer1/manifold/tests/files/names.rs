use crate::common;
use dope::native;
use dope_manifold::desk::disk;
use std::{fs, rc};

fn name(text: &str) -> std::ffi::CString {
    use dope::file::path::Relative;
    Relative::parse(text.as_bytes()).expect("path").into()
}

/// creates, writes, syncs and reads a file
#[test]
fn files() {
    common::run::<native::Engine>(1, |t| {
        use dope_sys::file::{CREATE, EXCL, RDWR};
        let home = common::home();
        let mut user = t.user(0);
        let work = disk::Work::Open {
            dir: common::open(&home),
            name: Some(name("files")),
            how: dope::file::How::new(CREATE | EXCL | RDWR, 0o600),
        };
        t.send(&mut user, work, &[]);
        assert!(user.wait.take(&mut t.host.desk).is_none());
        user.done(&t.host.desk).1.end();
        let Some(disk::Reply::File(file)) = user.wait.take(&mut t.host.desk) else {
            panic!("created")
        };
        assert!(user.wait.take(&mut t.host.desk).is_none());
        let file = rc::Rc::new(file);
        t.quit(&mut user.wait);
        let data: Vec<u8> = (0..100_000).map(|n| (n ^ (n >> 9)) as u8).collect();
        for (offset, part) in (0..).step_by(4096).zip(data.chunks(4096)) {
            let file = file.clone();
            t.send(&mut user, disk::Work::Write { file, offset }, part);
            t.done(&mut user);
        }
        let work = disk::Work::Sync {
            file: file.clone(),
            kind: dope_sys::file::Sync::All,
        };
        t.send(&mut user, work, &[]);
        t.done(&mut user);
        for (offset, part) in (0..).step_by(3000).zip(data.chunks(3000)) {
            t.send(&mut user, common::read(&file, offset, 3000), &[]);
            let (answer, mut busy) = user.done(&t.host.desk);
            assert!(matches!(answer, Ok(disk::Reply::Count(n)) if *n as usize == part.len()));
            assert_eq!(busy.take(part.len()), part);
            t.quit(&mut user.wait);
        }
        assert_eq!(fs::read(home.join("files")).expect("written"), data);
    });
}

#[test]
fn rename() {
    common::run::<native::Engine>(1, |t| {
        use dope_sys::file::Rename;
        use std::fs::remove_file;
        let home = common::home();
        let dir = common::open(&home);
        let [one, two] = ["one", "two"].map(|name| home.join(name));
        let work = |kind| disk::Work::Rename {
            dir: dir.clone(),
            names: ["one", "two"].map(name),
            kind,
        };
        let mut user = t.user(0);
        fs::write(&one, b"new").expect("one");
        fs::write(&two, b"kept").expect("two");
        t.send(&mut user, work(Rename::New), &[]);
        assert!(matches!(
            t.fault(&mut user),
            dope_sys::file::Open::Exists(_)
        ));
        assert_eq!(fs::read(&two).expect("kept"), b"kept");
        remove_file(&two).expect("free");
        t.send(&mut user, work(Rename::New), &[]);
        t.done(&mut user);
        assert_eq!(fs::read(&two).expect("renamed"), b"new");
        fs::write(&one, b"newer").expect("another");
        t.send(&mut user, work(Rename::Replace), &[]);
        t.done(&mut user);
        assert_eq!(fs::read(&two).expect("replaced"), b"newer");
        assert!(!one.exists());
    });
}

#[test]
fn unlink() {
    common::run::<native::Engine>(1, |t| {
        let home = common::home();
        let dir = common::open(&home);
        fs::write(home.join("file"), b"there").expect("file");
        let open = || disk::Work::Open {
            dir: dir.clone(),
            name: Some(name("file")),
            how: dope::file::How::READ,
        };
        let mut user = t.user(0);
        t.send(&mut user, open(), &[]);
        let answer = user.done(&t.host.desk).0;
        assert!(matches!(answer, Ok(disk::Reply::File(_))));
        t.quit(&mut user.wait);
        let work = disk::Work::Unlink {
            dir: dir.clone(),
            name: name("file"),
        };
        t.send(&mut user, work, &[]);
        t.done(&mut user);
        t.send(&mut user, open(), &[]);
        assert!(matches!(
            t.fault(&mut user),
            dope_sys::file::Open::Missing(_)
        ));
    });
}

/// a path from the program may lead out of the folder
#[test]
fn program() {
    common::run::<native::Engine>(1, |t| {
        use std::fs::create_dir;
        let home = common::home();
        let below = home.join("below");
        create_dir(&below).expect("below");
        let far = home.canonicalize().expect("home").join("file");
        fs::write(&far, b"there").expect("file");
        let mut user = t.user(0);
        for way in [far.as_path(), "../file".as_ref()] {
            use dope::file::path::Encode;
            let work = disk::Work::Open {
                dir: common::open(&below),
                name: Some(Encode::name(way).expect("no zero")),
                how: dope::file::How::READ,
            };
            t.send(&mut user, work, &[]);
            let answer = user.done(&t.host.desk).0;
            assert!(matches!(answer, Ok(disk::Reply::File(_))));
            t.quit(&mut user.wait);
        }
    });
}

#[test]
fn folder() {
    common::run::<native::Engine>(1, |t| {
        use std::{fs::metadata, os::unix::fs::PermissionsExt};
        let home = common::home();
        let work = |text| disk::Work::Folder {
            dir: common::open(&home),
            name: name(text),
            mode: 0o700,
        };
        let mut user = t.user(0);
        t.send(&mut user, work("folder"), &[]);
        t.done(&mut user);
        let found = metadata(home.join("folder")).expect("folder");
        assert!(found.is_dir());
        assert_eq!(found.permissions().mode() & 0o777, 0o700);
        t.send(&mut user, work("folder"), &[]);
        assert!(matches!(
            t.fault(&mut user),
            dope_sys::file::Open::Exists(_)
        ));
        t.send(&mut user, work("none/folder"), &[]);
        assert!(matches!(
            t.fault(&mut user),
            dope_sys::file::Open::Missing(_)
        ));
    });
}

/// an open dropped before, during and after the kernel runs it leaks no descriptor
#[test]
fn gone() {
    common::run::<native::Engine>(1, |t| {
        let home = common::home();
        let path = home.join("gone");
        fs::write(&path, b"page").expect("create");
        let target = path.canonicalize().expect("path");
        let count = || {
            use std::fs::read_dir;
            let open = read_dir("/proc/self/fd").expect("fds").flatten();
            let paths = open.filter_map(|entry| entry.path().read_link().ok());
            paths.filter(|path| *path == target).count()
        };
        let dir = common::open(&home);
        let mut user = t.user(0);
        for step in 0..3 {
            let work = disk::Work::Open {
                dir: dir.clone(),
                name: Some(name("gone")),
                how: dope::file::How::READ,
            };
            t.ask(&mut user, work, &[]);
            if step != 0 {
                use crate::common::NOW;
                use dope::timer::Due;
                t.call();
                t.ring.enter(NOW, Due::PAST);
            }
            if step == 2 {
                t.land();
                assert_eq!(count(), 1);
            }
            t.quit(&mut user.wait);
            if step == 1 {
                t.land();
            }
            assert_eq!(count(), 0);
            assert_eq!(rc::Rc::strong_count(&dir), 1);
        }
        let name = name("gone");
        t.send(&mut user, disk::Work::Unlink { dir, name }, &[]);
        t.done(&mut user);
        t.send(
            &mut user,
            common::read(&common::open("/dev/zero"), 0, 1),
            &[],
        );
        t.quit(&mut user.wait);
        t.send(
            &mut user,
            common::read(&common::open("/dev/zero"), 0, 2),
            &[],
        );
        assert_eq!(user.done(&t.host.desk).1.bytes().len(), 2);
        t.quit(&mut user.wait);
    });
}

#[test]
fn eof() {
    common::run::<native::Engine>(1, |t| {
        let home = common::home();
        let path = home.join("tiny");
        fs::write(&path, b"abc").expect("three");
        let file = common::open(path);
        let mut user = t.user(0);
        for (offset, n) in [(100, 0), (0, 3)] {
            t.send(&mut user, common::read(&file, offset, 3896), &[]);
            let (answer, busy) = user.done(&t.host.desk);
            assert!(matches!(answer, Ok(disk::Reply::Count(count)) if *count == n));
            assert_eq!(busy.bytes(), &b"abc"[..n as usize]);
            t.quit(&mut user.wait);
        }
    });
}
