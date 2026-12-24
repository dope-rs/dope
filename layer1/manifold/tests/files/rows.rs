use crate::common;
use dope::{native, timer};
use dope_manifold::desk::disk;
use dope_test::play;
use std::rc;

/// three questions for two rows: a row is free once its answer is read
#[test]
fn slow() {
    common::run::<native::Engine>(2, |t| {
        let file = common::open("/dev/zero");
        let mut users = [0, 1, 2].map(|at| t.user(at));
        for user in &mut users {
            t.ask(user, common::read(&file, 0, 16), &[]);
        }
        t.call();
        t.land();
        t.land();
        t.call();
        assert_eq!(rc::Rc::strong_count(&file), 2);
        assert!(!dope_test::Ear(t.bell).is_rung(2));
        for user in &mut users[..2] {
            assert_eq!(user.done(&t.host.desk).1.bytes(), &[0; 16]);
            t.settle(&mut user.wait);
        }
        t.call();
        t.land();
        for user in &mut users {
            assert_eq!(user.done(&t.host.desk).1.take(16), &[0; 16]);
            t.quit(&mut user.wait);
        }
        t.call();
        assert_eq!(rc::Rc::strong_count(&file), 1);
    });
}

/// a read whose asker left goes to nobody else
#[test]
fn shared() {
    common::run::<native::Engine>(2, |t| {
        let file = common::open("/dev/zero");
        let mut users = [0, 1, 2].map(|at| t.user(at));
        for (user, most) in users.iter_mut().zip(1..) {
            t.ask(user, common::read(&file, 0, most), &[]);
        }
        t.call();
        t.ring.enter(common::NOW, timer::Due::PAST);
        t.quit(&mut users[0].wait);
        t.call();
        assert_eq!(rc::Rc::strong_count(&file), 4);
        t.land();
        t.land();
        t.call();
        t.land();
        assert!(!dope_test::Ear(t.bell).is_rung(0));
        for (user, most) in users[1..].iter_mut().zip(2..) {
            assert_eq!(user.done(&t.host.desk).1.take(3), &[0; 3][..most]);
            t.quit(&mut user.wait);
        }
        t.call();
        assert_eq!(rc::Rc::strong_count(&file), 1);
    });
}

/// four writers on two rows, one of them leaves now and then
#[test]
fn crowd() {
    common::run::<native::Engine>(2, |t| {
        use std::{
            array::from_fn,
            fs::{File, read},
        };
        let home = common::home();
        let path = home.join("crowd");
        let file = rc::Rc::new(File::create(&path).expect("create").into());
        let mut users: [_; 4] = from_fn(|at| t.user(at as u32));
        let part = |round: u8, at: u8| [b'a' + round * 4 + at; 1500];
        for round in 0..5 {
            for (at, user) in (0..).zip(&mut users) {
                let work = disk::Work::Write {
                    file: rc::Rc::clone(&file),
                    offset: u64::from(round * 4 + at) * 1500,
                };
                t.ask(user, work, &part(round, at));
            }
            for turn in 0..2 {
                t.call();
                if turn == 0 && round % 2 == 0 {
                    t.quit(&mut users[usize::from(round) / 2 % 2].wait);
                }
                t.land();
                t.land();
            }
            for user in &mut users {
                t.quit(&mut user.wait);
            }
        }
        let text = read(&path).expect("text");
        assert_eq!(text.len(), 20 * 1500);
        for (number, bytes) in (0..).zip(text.chunks(1500)) {
            assert_eq!(bytes, part(number / 4, number % 4), "part {number}");
        }
    });
}

/// a short write is continued where it stopped
#[test]
fn short() {
    let net = play::Net::new();
    common::run::<play::Engine>(1, |t| {
        use dope_sys::file::Open;
        use dope_test::play::What;
        use std::{num::NonZeroI32, os::fd::AsFd};
        let file = common::open("/dev/null");
        let write = || disk::Work::Write {
            file: file.clone(),
            offset: 21,
        };
        let mut user = t.user(0);
        t.ask(&mut user, write(), b"abcdefgh");
        t.call();
        let mut addr = 0;
        for (done, count) in [(0, 2), (2, 3), (5, 3)] {
            assert!(!dope_test::Ear(t.bell).is_rung(0));
            t.ring.enter(common::NOW, timer::Due::PAST);
            let entry = net.file(file.as_fd(), count);
            if done == 0 {
                addr = entry.address;
            }
            let rest = (addr + done, 21 + done, 8 - done as u32);
            assert_eq!((entry.address, entry.offset, entry.length), rest);
            t.land();
        }
        assert!(dope_test::Ear(t.bell).is_rung(0));
        t.done(&mut user);
        assert_eq!(net.log(), [What::Write; 3]);
        t.ask(&mut user, write(), b"x");
        t.call();
        t.ring.enter(common::NOW, timer::Due::PAST);
        net.file(file.as_fd(), -5);
        t.land();
        let Open::Failed(code) = t.fault(&mut user) else {
            panic!("a fault of the disk")
        };
        assert_eq!(NonZeroI32::from(code).get(), 5);
    });
}

/// one request for each question, over the asker's own bytes
#[test]
fn once() {
    let net = play::Net::new();
    common::run::<play::Engine>(1, |t| {
        use dope_manifold::desk::disk::Reply;
        use std::os::fd::AsFd;
        let file = common::open("/dev/null");
        let mut user = t.user(0);
        net.watch();
        t.ask(&mut user, common::read(&file, 21, 100), &[]);
        t.call();
        t.ring.enter(common::NOW, timer::Due::PAST);
        assert_eq!(net.trace(), ["read 0:100 at 21, go"]);
        net.file(file.as_fd(), 0);
        t.land();
        let answer = user.done(&t.host.desk).0;
        assert!(matches!(answer, Ok(Reply::Count(0))));
        t.quit(&mut user.wait);
        net.trace();
        for text in [&b"first"[..], b"second", b"third"] {
            let work = disk::Work::Write {
                file: file.clone(),
                offset: 0,
            };
            let at = t.ask(&mut user, work, text).addr() as u64;
            t.call();
            t.ring.enter(common::NOW, timer::Due::PAST);
            assert_eq!(net.trace(), [format!("write 0:{} at 0, go", text.len())]);
            let entry = net.file(file.as_fd(), text.len() as i32);
            assert_eq!(entry.address, at, "written where they are read");
            t.land();
            t.done(&mut user);
            net.trace();
        }
    });
}

/// three writes fill more than one page, later ones use the disk's page again
#[test]
fn back() {
    let net = play::Net::new();
    common::run::<play::Engine>(1, |t| {
        use std::os::fd::AsFd;
        let file = common::open("/dev/null");
        let write = || disk::Work::Write {
            file: file.clone(),
            offset: 0,
        };
        let mut users = [0, 1, 2].map(|at| t.user(at));
        for user in &mut users {
            t.ask(user, write(), &[b'x'; 4000]);
        }
        for user in &mut users {
            t.call();
            t.ring.enter(common::NOW, timer::Due::PAST);
            net.file(file.as_fd(), 4000);
            t.land();
            t.done(user);
        }
        for _ in 0..3 {
            let user = &mut users[0];
            let at = t.ask(user, write(), b"alone").addr() as u64;
            t.call();
            t.ring.enter(common::NOW, timer::Due::PAST);
            let entry = net.file(file.as_fd(), 5);
            assert_eq!(entry.address, at, "written where they are read");
            t.land();
            t.done(user);
        }
    });
}
