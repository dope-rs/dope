use dope_sys::thread;
use std::{io::Read as _, process};

fn child(name: &str) -> process::ExitStatus {
    use std::{env::current_exe, process::Command};
    Command::new(current_exe().expect("path"))
        .args(["--exact", name, "--ignored"])
        .output()
        .expect("child")
        .status
}

#[test]
fn twice() {
    assert_eq!(child("once").code(), Some(0));
    assert_eq!(child("stuck").code(), Some(128 + libc::SIGINT));
    assert_eq!(child("same").code(), Some(128 + libc::SIGTERM));
    assert_eq!(child("held").code(), Some(0));
    assert_eq!(child("loose").code(), Some(128 + libc::SIGINT));
}

#[test]
#[ignore = "a child"]
fn once() {
    let mut end = thread::Stop::listen().expect("listen");
    assert!(thread::Stop::listen().is_err());
    // SAFETY: a signal to this thread
    unsafe { libc::raise(libc::SIGTERM) };
    assert_eq!(end.read(&mut [0]).expect("read"), 0);
}

#[test]
#[ignore = "a child"]
fn stuck() {
    let _end = thread::Stop::listen().expect("listen");
    // SAFETY: two signals to this thread
    unsafe {
        libc::raise(libc::SIGTERM);
        libc::raise(libc::SIGINT)
    };
}

#[test]
#[ignore = "a child"]
fn same() {
    let _end = thread::Stop::listen().expect("listen");
    // SAFETY: two signals to this thread
    unsafe {
        libc::raise(libc::SIGTERM);
        libc::raise(libc::SIGTERM)
    };
}

#[test]
#[ignore = "a child"]
fn held() {
    let _hold = thread::Stop::hold();
    let mut end = thread::Stop::listen().expect("listen");
    // SAFETY: three signals to this thread
    unsafe {
        libc::raise(libc::SIGTERM);
        libc::raise(libc::SIGINT);
        libc::raise(libc::SIGTERM)
    };
    assert_eq!(end.read(&mut [0]).expect("read"), 0);
}

#[test]
#[ignore = "a child"]
fn loose() {
    let _end = thread::Stop::listen().expect("listen");
    let [first, second] = [thread::Stop::hold(), thread::Stop::hold()];
    // SAFETY: signals to this thread: one, one under each hold, one after the last
    unsafe {
        libc::raise(libc::SIGTERM);
        libc::raise(libc::SIGINT);
        drop(first);
        libc::raise(libc::SIGINT);
        drop(second);
        libc::raise(libc::SIGINT)
    };
}
