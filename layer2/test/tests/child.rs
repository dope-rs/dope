use std::{io::Write as _, os::unix::process::ExitStatusExt as _};

#[test]
fn lives() {
    dope_test::Child::new("exits").lives();
}

#[test]
#[ignore = "child"]
fn exits() {}

#[test]
fn ends() {
    let Err(cause) = dope_test::Server::heard(&["--exact", "none"]) else {
        panic!("somebody listens")
    };
    let text = cause.to_string();
    assert!(text.ends_with("ended, exit status: 101"), "{text}");
}

/// nobody listens at a free address, though children that are just started hold all that is open
#[test]
fn free() {
    use std::thread::scope;
    let starts = || {
        for _ in 0..10 {
            use std::process::Command;
            assert!(Command::new("true").status().expect("a child").success());
        }
    };
    scope(|scope| {
        for _ in 0..4 {
            scope.spawn(starts);
        }
        for _ in 0..20 {
            for at in dope_test::Server::free::<3>().expect("addresses") {
                use std::net::TcpStream;
                assert!(TcpStream::connect(at).is_err(), "{at}");
            }
        }
    });
}

#[test]
fn absent() {
    use std::panic::catch_unwind;
    for name in ["nobody", "breaks"] {
        assert!(
            catch_unwind(|| dope_test::Child::new(name).lives()).is_err(),
            "{name}"
        );
    }
    assert!(catch_unwind(|| dope_test::Child::new("exits").dies("a cause")).is_err());
    assert!(catch_unwind(|| dope_test::Child::new("stops").dies("another cause")).is_err());
}

#[test]
#[ignore = "child"]
fn breaks() {
    panic!("a test that fails");
}

#[test]
fn dies() {
    dope_test::Child::new("stops").dies("a cause");
}

#[test]
#[ignore = "child"]
fn stops() {
    use dope_sys::kernel::raw::Native;
    Native::invalid(format_args!("a cause"));
}

#[test]
fn live() {
    use dope_test::Live;
    use std::cell::Cell;
    let count = Cell::new(0);
    let both = [Live::new(&count), Live::new(&count)];
    assert_eq!(count.get(), 2);
    drop(both);
    assert_eq!(count.get(), 0);
}

#[test]
fn hangs() {
    use std::time::{Duration, Instant};
    let begin = Instant::now();
    let limit = Duration::from_millis(300);
    let output = dope_test::Child::new("sleeps").within(limit).output();
    assert_eq!(output.status.signal(), Some(9));
    let spent = begin.elapsed();
    assert!(spent >= limit && spent < 20 * limit, "{spent:?}");
}

#[test]
#[ignore = "child"]
fn sleeps() {
    loop {
        use std::thread::park;
        park();
    }
}

#[test]
fn floods() {
    let output = dope_test::Child::new("writes").output();
    assert_eq!(output.stderr.len(), 1 << 20);
    assert_eq!(output.status.code(), Some(101), "its pipe is closed");
}

#[test]
#[ignore = "child"]
fn writes() {
    use std::io::stderr;
    let bytes = [b'x'; 4096];
    while stderr().write_all(&bytes).is_ok() {}
    panic!("closed");
}

#[test]
fn stdin() {
    use std::io::pipe;
    let (input, mut text) = pipe().expect("pipe");
    text.write_all(b"case").expect("text");
    drop(text);
    dope_test::Child::new("reads").stdin(input).lives();
}

#[test]
#[ignore = "child"]
fn reads() {
    use std::io::{self, read_to_string};
    assert_eq!(read_to_string(io::stdin()).expect("text"), "case");
}
