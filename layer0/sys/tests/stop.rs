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
fn place() {
    assert_eq!(child("after").code(), Some(0));
    assert_eq!(child("gone").code(), Some(128 + libc::SIGTERM));
    assert_eq!(child("stale").code(), Some(0));
}

#[test]
#[ignore = "a child"]
fn once() {
    let mut stop = thread::Stop::listen().expect("listen");
    assert!(thread::Stop::listen().is_err());
    // SAFETY: a signal to this thread
    unsafe { libc::raise(libc::SIGTERM) };
    assert_eq!(stop.end.read(&mut [0]).expect("read"), 0);
}

#[test]
#[ignore = "a child"]
fn stuck() {
    let _stop = thread::Stop::listen().expect("listen");
    // SAFETY: two signals to this thread
    unsafe {
        libc::raise(libc::SIGTERM);
        libc::raise(libc::SIGINT)
    };
}

#[test]
#[ignore = "a child"]
fn same() {
    let _stop = thread::Stop::listen().expect("listen");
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
    let mut stop = thread::Stop::listen().expect("listen");
    // SAFETY: three signals to this thread
    unsafe {
        libc::raise(libc::SIGTERM);
        libc::raise(libc::SIGINT);
        libc::raise(libc::SIGTERM)
    };
    assert_eq!(stop.end.read(&mut [0]).expect("read"), 0);
}

#[test]
#[ignore = "a child"]
fn loose() {
    let _stop = thread::Stop::listen().expect("listen");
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

#[test]
#[ignore = "a child"]
fn after() {
    drop(thread::Stop::listen().expect("listen"));
    let mut stop = thread::Stop::listen().expect("the first one is gone");
    // SAFETY: a signal to this thread
    unsafe { libc::raise(libc::SIGTERM) };
    assert_eq!(stop.end.read(&mut [0]).expect("read"), 0);
}

#[test]
#[ignore = "a child"]
fn gone() {
    drop(thread::Stop::listen().expect("listen"));
    // SAFETY: a signal to this thread, for which nobody listens
    unsafe { libc::raise(libc::SIGTERM) };
}

#[test]
#[ignore = "a child"]
fn stale() {
    use std::io::pipe;
    let spare = pipe().expect("pipe");
    let told = thread::Stop::listen().expect("listen");
    // SAFETY: a signal to this thread
    unsafe { libc::raise(libc::SIGTERM) };
    // the next pipe has the number that was closed for the first listener
    drop(spare.0);
    let mut stop = thread::Stop::listen().expect("the first one is told");
    drop(told);
    assert!(thread::Stop::listen().is_err(), "it takes no other's place");
    // SAFETY: a signal to this thread
    unsafe { libc::raise(libc::SIGTERM) };
    assert_eq!(stop.end.read(&mut [0]).expect("read"), 0);
}
