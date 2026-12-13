use std::{os::fd::AsFd, ptr};

use dope_core::{Backend, Errno, platform::poll::Set};
use dope_sys::io::{fd::Fd as _, pipe::Pipe as _};

#[test]
fn retire_keeps_indices() {
    let (first, closed) = Backend::nonblocking().expect("first pipe");
    let (second, sender) = Backend::nonblocking().expect("second pipe");
    let parents = [second];
    let mut set = Set::try_new([first.as_fd()], &parents, AsFd::as_fd).expect("registrations");
    assert!(set.poll(0).expect("idle poll").is_none());
    drop(closed);
    Backend::write::<Errno>(sender.as_fd(), &[1]).expect("second notification");
    let ready = set
        .poll(0)
        .expect("closed readiness")
        .expect("closed entry");
    assert!(ready.parent().is_none());
    ready.retire();
    let ready = set.poll(0).expect("worker readiness").expect("worker");
    assert!(ptr::eq(ready.parent().expect("parent"), &parents[0]));
}
