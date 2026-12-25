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
        let home = common::home();
        let dir = common::open(&home);
        let [one, two] = ["one", "two"].map(|name| home.join(name));
        let work = |kind| disk::Work::Rename {
            dirs: [dir.clone(), dir.clone()],
            names: ["one", "two"].map(name),
            kind,
        };
        let mut user = t.user(0);
        fs::write(&one, b"new").expect("one");
        fs::write(&two, b"kept").expect("two");
        t.send(&mut user, work(dope_sys::file::Rename::New), &[]);
        assert!(matches!(
            t.fault(&mut user),
            dope_sys::file::Open::Exists(_)
        ));
        assert_eq!(fs::read(&two).expect("kept"), b"kept");
        fs::remove_file(&two).expect("free");
        t.send(&mut user, work(dope_sys::file::Rename::New), &[]);
        t.done(&mut user);
        assert_eq!(fs::read(&two).expect("renamed"), b"new");
        fs::write(&one, b"newer").expect("another");
        t.send(&mut user, work(dope_sys::file::Rename::Replace), &[]);
        t.done(&mut user);
        assert_eq!(fs::read(&two).expect("replaced"), b"newer");
        assert!(!one.exists());
    });
}

/// a file takes the place of another, by a name for a moment of which nothing is left
#[test]
fn place() {
    common::run::<native::Engine>(1, |t| {
        use dope_sys::file::Kind;
        let home = common::home();
        let dir = common::open(&home);
        let new = home.join("..").join("place-new");
        fs::write(&new, b"new").expect("a file elsewhere");
        fs::write(home.join("old"), b"old").expect("old");
        fs::create_dir(home.join("room")).expect("a folder");
        let work = |to, kind| disk::Work::Link {
            file: common::open(&new),
            dir: dir.clone(),
            name: name(to),
            kind,
        };
        let names = || fs::read_dir(&home).expect("names").count();
        let mut user = t.user(0);
        t.send(&mut user, work("old", dope_sys::file::Rename::New), &[]);
        assert!(matches!(
            t.fault(&mut user),
            dope_sys::file::Open::Exists(_)
        ));
        assert_eq!(fs::read(home.join("old")).expect("old"), b"old");
        t.steps(&mut user, work("old", dope_sys::file::Rename::Replace), 2);
        t.done(&mut user);
        assert_eq!(fs::read(home.join("old")).expect("new"), b"new");
        assert_eq!(names(), 2);
        t.steps(&mut user, work("room", dope_sys::file::Rename::Replace), 3);
        t.fault(&mut user);
        assert_eq!(names(), 2, "what could not take the place is gone");
        t.steps(&mut user, work("free", dope_sys::file::Rename::Replace), 2);
        t.done(&mut user);
        assert_eq!(names(), 3);
        // whoever asked may leave between the two steps
        t.ask(
            &mut user,
            work("last", dope_sys::file::Rename::Replace),
            &[],
        );
        t.call();
        t.quit(&mut user.wait);
        t.land();
        t.land();
        assert_eq!((names(), home.join("last").exists()), (4, true));

        for (at, want) in [
            ("old", Some(Kind::File)),
            ("room", Some(Kind::Folder)),
            ("no", None),
        ] {
            let (dir, name) = (dir.clone(), name(at));
            t.send(&mut user, disk::Work::Facts { dir, name }, &[]);
            let answer = user.done(&t.host.desk).0;
            let found = match answer {
                Ok(disk::Reply::Facts(facts)) => Some(facts.kind),
                _ => None,
            };
            assert_eq!(found, want, "{at}");
            t.quit(&mut user.wait);
        }
        fs::remove_file(new).expect("clean");
    });
}

/// a call whose asker leaves is ended, and its job is for the next one
#[test]
fn leaves() {
    common::run::<native::Engine>(1, |t| {
        use std::{
            net::SocketAddr,
            os::{fd::OwnedFd, unix::net::UnixDatagram},
            time::Duration,
        };
        let [door, full] = [(); 2].map(|()| {
            use std::net::{Ipv4Addr, TcpListener};
            let door = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).expect("a door");
            let at = door.local_addr().expect("an address");
            (door, at)
        });
        let short = Duration::from_millis(200);
        let mut line = Vec::new();
        let cause = loop {
            use std::net::TcpStream;
            match TcpStream::connect_timeout(&full.1, short) {
                Ok(peer) => line.push(peer),
                Err(cause) => break cause,
            }
        };
        let file = |own: OwnedFd| {
            use dope::file::File;
            use dope_sys::ring::raw::Kernel as _;
            use std::os::fd::AsFd as _;
            native::Engine::unblock(own.as_fd());
            rc::Rc::new(File::from(own))
        };
        let dial = |to: SocketAddr| {
            use dope::socket::Peer;
            let peer = Peer::Inet((&to).into());
            let file = file(peer.socket().expect("a socket"));
            (
                disk::Work::Dial {
                    file: file.clone(),
                    peer,
                },
                file,
            )
        };
        let (ours, _peer) = UnixDatagram::pair().expect("two ends");
        let ours = file(ours.into());
        let mut user = t.user(0);
        for at in 0..3 {
            use dope_manifold::worker::Run;
            use dope_sys::ring::raw::NOWHERE;
            use std::{io::ErrorKind, thread::sleep};
            let (work, file) = match at {
                // macOS sends everybody away whom the line has no place for
                0 | 1 if cause.kind() != ErrorKind::TimedOut => continue,
                0 | 1 => dial(full.1),
                _ => (common::read(&ours, NOWHERE, 9), ours.clone()),
            };
            let held = rc::Rc::strong_count(&file);
            t.ask(&mut user, work, &[]);
            for _ in 0..5 {
                assert_eq!(t.turn(), Run::None, "{at}: it waits");
                sleep(Duration::from_millis(1));
            }
            t.quit(&mut user.wait);
            let mut tries = 0..1000;
            while t.turn() != Run::Some {
                tries.next().expect("an end");
                sleep(Duration::from_millis(1));
            }
            assert_eq!(
                rc::Rc::strong_count(&file),
                held - 1,
                "{at}: its job is free"
            );
        }
        let (work, _file) = dial(door.1);
        t.send(&mut user, work, &[]);
        t.done(&mut user);
        door.0.accept().expect("the call");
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
        let home = common::home();
        let below = home.join("below");
        fs::create_dir(&below).expect("below");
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
            let open = fs::read_dir("/proc/self/fd").expect("fds").flatten();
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
