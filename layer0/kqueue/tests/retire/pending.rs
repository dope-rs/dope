use crate::common::Failure;
use crate::common::slots::Slots;
use dope_kqueue::reactor::watch;
use dope_kqueue::store::table;

use std::{num::NonZeroUsize, os::fd::AsFd as _, time::Duration};

use dope_kqueue::Backend;
use dope_sys::{
    Errno,
    io::{fd::Fd as _, socket::Prepare as _},
    table::closed,
};
use dope_test::harness::scenario::process::Child;
use o3::mem::quota;

use crate::common::{
    slots::inputs::{Layout, Physical},
    socket::try_pair,
};

type Files = table::Files<Slots>;
type Poll = watch::Poll<Slots, Failure>;

#[test]
fn clear_edits() {
    if !Child::try_run("retire::pending::clear_edits").expect("isolated process") {
        return;
    }
    let mut poll = Poll::try_new().expect("poll owner");
    let mut files = Files::try_new(Layout).expect("file table");
    let first = Physical::at::<0>();
    let second = Physical::at::<1>();
    let (handle, _peer) = try_pair().expect("first socket");
    files.install(first, handle).expect("first owner");
    let raw = files.raw(first).expect("first descriptor");
    files
        .output::<{ libc::EVFILT_READ }>(first)
        .expect("pending read delete")
        .1
        .delete();
    files
        .output::<{ libc::EVFILT_WRITE }>(first)
        .expect("pending write delete")
        .1
        .delete();
    let (next, mut peer) = try_pair().expect("replacement socket");
    assert_eq!(files.close(first), closed::File::Closed(Ok(())));
    assert!(files.changes().is_empty());

    let reused = Backend::duplicate::<Errno>(next.as_fd()).expect("reused descriptor");
    let handle = Backend::adopt(reused).expect("replacement admission");
    files.install(second, handle).expect("replacement owner");
    assert_eq!(files.raw(second), Some(raw));
    let key = NonZeroUsize::MIN;
    files
        .output::<{ libc::EVFILT_READ }>(second)
        .expect("replacement read")
        .1
        .arm(libc::EV_ADD | libc::EV_DISPATCH, key);
    peer.write_all(b"x").expect("replacement peer write");
    let source = quota::Ledger::<()>::new(1);
    let mut budget = source.lease_up::<()>(usize::MAX);
    let mut storage = Poll::storage();
    let mut events = poll
        .wait(
            &mut files,
            &mut storage,
            1,
            Some(Duration::ZERO),
            &mut budget,
        )
        .expect("replacement filter remains registered");
    assert_eq!(
        events.next().expect("replacement readiness").data(),
        key.get()
    );
    assert!(events.next().is_none());
    assert!(files.changes().is_empty());
}
