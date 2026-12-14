use std::os::fd::AsFd as _;

use dope_core::{Backend, Errno};
use dope_sys::io::{fd::Fd as _, pipe::Pipe as _, poll};

#[test]
fn keep_indices() {
    let (first, closed) = Backend::nonblocking().expect("first pipe");
    let (second, sender) = Backend::nonblocking().expect("second pipe");
    let mut set = poll::Entries::try_new(vec![
        poll::Entry::readable(first.as_fd()),
        poll::Entry::readable(second.as_fd()),
    ])
    .expect("registrations");
    assert!(set.wait::<Backend>(0).expect("idle poll").is_none());
    drop(closed);
    Backend::write::<Errno>(sender.as_fd(), &[1]).expect("second notification");
    let ready = set
        .wait::<Backend>(0)
        .expect("closed readiness")
        .expect("closed entry");
    assert!(ready[0].is_ready() && ready[1].is_ready());
    ready[0].retire();
    let ready = set
        .wait::<Backend>(0)
        .expect("worker readiness")
        .expect("worker");
    assert!(!ready[0].is_ready() && ready[1].is_ready());
}
