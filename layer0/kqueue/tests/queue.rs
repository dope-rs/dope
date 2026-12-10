use crate::common::slots::inputs::Layout;
pub mod common;

use crate::common::slots::Slots;
use dope_kqueue::reactor::watch;
use dope_kqueue::store::table;

use std::{
    fs,
    num::NonZeroUsize,
    os::fd::{AsFd as _, AsRawFd as _},
    time,
};

use dope_kqueue::Backend;
use dope_sys::{
    Errno,
    io::reactor::ready::{self, Poll as _, delivery::Event as _},
    table::{Files as _, change::Interest as _},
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
    // SAFETY: the live queue owns this descriptor; F_GETFD takes no extra argument.
    let flags = unsafe { libc::fcntl(queue.as_fd().as_raw_fd(), libc::F_GETFD) };
    assert!(flags >= 0);
    assert_ne!(flags & libc::FD_CLOEXEC, 0);
}

#[test]
fn fault_stops_native_work() {
    use std::ops::ControlFlow;

    let mut queue = Poll::try_new().expect("kqueue creation must succeed");
    let mut calls = 0;
    let first = queue.execute(
        || {
            calls += 1;
            Ok::<_, dope_sys::Errno>(7)
        },
        Failure::System,
    );
    assert_eq!(first, ControlFlow::Continue(7));
    assert_eq!(queue.check(), Ok(()));
    let second = queue.execute(
        || {
            calls += 1;
            Err::<(), _>(dope_sys::Errno::BAD_DESCRIPTOR)
        },
        Failure::System,
    );
    assert_eq!(second, ControlFlow::Break(()));
    let third = queue.execute(
        || {
            calls += 1;
            Err::<(), _>(dope_sys::Errno::CANCELED)
        },
        Failure::System,
    );
    assert_eq!(third, ControlFlow::Break(()));
    assert_eq!(calls, 2);
    assert_eq!(
        queue.check(),
        Err(Failure::System(dope_sys::Errno::BAD_DESCRIPTOR))
    );
}

#[test]
fn returns_ready_events() {
    let mut queue = Poll::try_new().expect("kqueue creation must succeed");
    let mut files = Files::try_new(Layout).expect("file table must allocate");
    let mut storage = Poll::storage();
    let source = quota::Ledger::<()>::new(1);
    let mut budget = quota::Lease::<()>::reserve_all(&source);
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
    assert_eq!(budget.remaining(), 1);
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
    assert_eq!(budget.remaining(), 0);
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
    let mut budget = quota::Lease::<()>::reserve_all(&source);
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
    let mut budget = quota::Lease::<()>::reserve_all(&source);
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
    use dope_sys::{Cloexec, Nonblock, io::fd::Fd};

    let file = fs::File::open("/dev/null").expect("native descriptor");
    Backend::set::<{ libc::F_SETFL }, Errno>(file.as_fd(), libc::O_APPEND)
        .expect("initial status flag");
    Backend::try_update::<Nonblock>(file.as_fd()).expect("nonblocking status");
    Backend::update::<Nonblock>(file.as_fd()).expect("retrying nonblocking status");
    // SAFETY: the command reads scalar status flags from this live descriptor.
    let status = unsafe { libc::fcntl(file.as_raw_fd(), libc::F_GETFL) };
    assert!(status >= 0, "native status flags");
    assert_eq!(
        status & (libc::O_APPEND | libc::O_NONBLOCK),
        libc::O_APPEND | libc::O_NONBLOCK,
    );
    <Backend as Fd>::remove::<Nonblock>(file.as_fd()).expect("blocking status");
    // SAFETY: the command reads scalar status flags from this live descriptor.
    let status = unsafe { libc::fcntl(file.as_raw_fd(), libc::F_GETFL) };
    assert!(status >= 0, "native status flags");
    assert_eq!(status & (libc::O_APPEND | libc::O_NONBLOCK), libc::O_APPEND);
    Backend::set::<{ libc::F_SETFD }, Errno>(file.as_fd(), 0).expect("clear descriptor flag");
    Backend::try_update::<Cloexec>(file.as_fd()).expect("close on exec");
    // SAFETY: the command reads scalar descriptor flags from this live descriptor.
    let flags = unsafe { libc::fcntl(file.as_raw_fd(), libc::F_GETFD) };
    assert!(flags >= 0, "native descriptor flags");
    assert_eq!(flags & libc::FD_CLOEXEC, libc::FD_CLOEXEC);
}
