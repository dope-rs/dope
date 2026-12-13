use crate::common::slots::inputs::Layout;
pub mod common;

use crate::common::slots::Slots;
use dope_kqueue::reactor::watch;
use dope_kqueue::store::table;

use std::{fs, num::NonZeroUsize, os::fd::AsFd as _, time};

use dope_kqueue::Backend;
use dope_kqueue::{
    reactor::ready::{Poll as _, delivery::Event as _},
    table::{Files as _, change::Interest as _},
};
use dope_sys::{
    Cloexec, Errno, Nonblock,
    io::{fd::Fd, reactor::ready},
};
use o3::mem::quota;

use crate::common::{
    Failure,
    socket::{Peer, try_pair},
};

type Files = table::Files<Slots>;
type Poll = watch::Poll<Slots, Failure>;

#[test]
fn owns_cloexec_fd() {
    let queue = Poll::try_new().expect("kqueue creation must succeed");
    let flags = Backend::flags::<Cloexec>(queue.as_fd()).expect("queue flags");
    assert_ne!(flags & libc::FD_CLOEXEC, 0);
}

#[test]
fn fault_stops_native_work() {
    use crate::common::cancel::write::{Blocked, Key};
    use dope_kqueue::{output, reactor::retry::State as _, table::change::Changes as _};
    use dope_sys::io::reactor::complete::Queue as _;

    let mut write = Blocked::try_new().expect("blocked write");
    let source = quota::Ledger::<()>::new(1);
    let mut budget = source.lease_up::<()>(1);
    let mut storage = Poll::storage();
    let _ = write
        .poll
        .wait(
            &mut write.files,
            &mut storage,
            0,
            Some(time::Duration::ZERO),
            &mut budget,
        )
        .expect("install write interest");
    assert_eq!(write.poll.check(), Ok(()));
    let first = Failure::System(Errno::BAD_DESCRIPTOR);
    assert_eq!(write.poll.fail(first), first);
    assert_eq!(write.poll.fail(Failure::System(Errno::CANCELED)), first);
    let vacant = write.queue.vacant().expect("retry vacancy");
    output::Retry::new(&mut write.files, &mut write.state, &mut write.poll).dispatch(
        Key::Active,
        None,
        vacant,
    );
    assert_eq!(write.poll.check(), Err(first));
    assert_eq!(write.state.first(), Some(Key::Active));
    assert!(write.queue.is_empty());
    assert!(write.files.changes().is_empty());
}

#[test]
fn returns_ready_events() {
    let mut queue = Poll::try_new().expect("kqueue creation must succeed");
    let mut files = Files::try_new(Layout).expect("file table must allocate");
    let mut storage = Poll::storage();
    let source = quota::Ledger::<()>::new(1);
    let mut budget = source.lease_up::<()>(usize::MAX);
    assert!(
        queue
            .wait(
                &mut files,
                &mut storage,
                4,
                Some(time::Duration::ZERO),
                &mut budget
            )
            .expect("empty poll must succeed")
            .next()
            .is_none()
    );

    let (handle, mut write) = try_pair().expect("socket pair");
    assert_eq!(*budget.item(), 1);
    let accepted = files
        .establish(handle)
        .expect("accepted prefix must have one free row");
    files
        .try_read(accepted.physical())
        .expect("accepted descriptor must be registered")
        .arm(
            libc::EV_ADD | libc::EV_CLEAR,
            NonZeroUsize::new(1).expect("nonzero token"),
        );
    write
        .write_all(b"x")
        .expect("registered descriptor must become ready");
    let mut events = queue
        .wait(
            &mut files,
            &mut storage,
            4,
            Some(time::Duration::ZERO),
            &mut budget,
        )
        .expect("ready poll must succeed");
    let event = events.next().expect("the ready event must be returned");
    assert_eq!(event.filter(), libc::EVFILT_READ);
    assert_eq!(event.error(), None);
    assert_eq!(event.data(), 1);
    assert!(events.next().is_none());
    assert_eq!(*budget.item(), 0);
    assert!(
        queue
            .wait(
                &mut files,
                &mut storage,
                4,
                Some(time::Duration::ZERO),
                &mut budget
            )
            .expect("cleared poll must succeed")
            .next()
            .is_none()
    );
}

#[test]
fn rejects_large_timeout() {
    let mut queue = Poll::try_new().expect("kqueue creation must succeed");
    let mut files = Files::try_new(Layout).expect("file table must allocate");
    let mut storage = Poll::storage();
    let source = quota::Ledger::<()>::new(0);
    let mut budget = source.lease_up::<()>(usize::MAX);
    assert!(matches!(
        queue.wait(
            &mut files,
            &mut storage,
            1,
            Some(time::Duration::MAX),
            &mut budget,
        ),
        Err(Failure::Ready(ready::Cause::Timeout(timeout))) if timeout == time::Duration::MAX
    ));
    assert_eq!(queue.check(), Ok(()));
}

#[test]
fn retains_pending_events() {
    let mut queue = Poll::try_new().expect("kqueue creation must succeed");
    let mut files = Files::try_new(Layout).expect("file table must allocate");
    let mut storage = Poll::storage();
    let source = quota::Ledger::<()>::new(0);
    let mut budget = source.lease_up::<()>(usize::MAX);
    let mut pairs = Peer::try_pairs(&mut queue, &mut files).expect("registered socket pairs");
    for (_, write) in &mut pairs {
        write
            .write_all(b"x")
            .expect("registered descriptor must become ready");
    }
    assert!(
        queue
            .wait(
                &mut files,
                &mut storage,
                0,
                Some(time::Duration::ZERO),
                &mut budget
            )
            .expect("zero delivery budget must retain every pending event")
            .next()
            .is_none()
    );
    let mut ids: Vec<_> = queue
        .wait(
            &mut files,
            &mut storage,
            1,
            Some(time::Duration::ZERO),
            &mut budget,
        )
        .expect("one event must fit the delivery budget")
        .map(|event| event.data())
        .collect();
    assert_eq!(ids.len(), 1);
    let rest: Vec<_> = queue
        .wait(
            &mut files,
            &mut storage,
            usize::MAX,
            Some(time::Duration::ZERO),
            &mut budget,
        )
        .expect("remaining events must fit physical storage")
        .map(|event| event.data())
        .collect();
    assert_eq!(rest.len(), 2);
    ids.extend(rest);
    ids.sort_unstable();
    assert_eq!(ids, [1, 2, 3]);
}

#[test]
fn flag_updates_keep_status() {
    let file = fs::File::open("/dev/null").expect("native descriptor");
    Backend::set::<{ libc::F_SETFL }, Errno>(file.as_fd(), libc::O_APPEND)
        .expect("initial status flag");
    Backend::try_update::<Nonblock>(file.as_fd()).expect("nonblocking status");
    Backend::update::<Nonblock>(file.as_fd()).expect("retrying nonblocking status");
    let status = Backend::flags::<Nonblock>(file.as_fd()).expect("native status flags");
    assert_eq!(
        status & (libc::O_APPEND | libc::O_NONBLOCK),
        libc::O_APPEND | libc::O_NONBLOCK,
    );
    <Backend as Fd>::remove::<Nonblock>(file.as_fd()).expect("blocking status");
    let status = Backend::flags::<Nonblock>(file.as_fd()).expect("native status flags");
    assert_eq!(status & (libc::O_APPEND | libc::O_NONBLOCK), libc::O_APPEND);
    Backend::set::<{ libc::F_SETFD }, Errno>(file.as_fd(), 0).expect("clear descriptor flag");
    Backend::try_update::<Cloexec>(file.as_fd()).expect("close on exec");
    let flags = Backend::flags::<Cloexec>(file.as_fd()).expect("native descriptor flags");
    assert_eq!(flags & libc::FD_CLOEXEC, libc::FD_CLOEXEC);
}
