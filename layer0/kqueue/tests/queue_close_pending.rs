pub mod common;

use crate::common::Failure;
use crate::common::slots::Slots;
use dope_kqueue::reactor::watch;
use dope_kqueue::store::table;

use std::{num::NonZeroUsize, os::fd::AsFd as _, time::Duration};

use dope_kqueue::Backend;
use dope_sys::{
    Errno,
    io::{
        fd::Fd as _,
        reactor::ready::{Poll as _, delivery::Event as _},
        socket::Prepare as _,
    },
    table::{
        Files as _,
        change::{Changes as _, Interest as _},
        closed,
    },
};
use o3::mem::quota;

use crate::common::{
    slots::inputs::{Layout, Physical},
    socket::try_pair,
};

type Files = table::Files<Slots>;
type Poll = watch::Poll<Slots, Failure>;

#[test]
fn close_clears_edits() {
    let mut poll = Poll::try_new().expect("poll owner");
    let mut files = Files::try_new(Layout).expect("file table");
    let first = Physical::at::<0>();
    let second = Physical::at::<1>();
    let (handle, _peer) = try_pair().expect("first socket");
    files.install(first, handle).expect("first owner");
    let raw = files.raw(first).expect("first descriptor");
    files.try_read(first).expect("pending read delete").delete();
    files
        .try_write(first)
        .expect("pending write delete")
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
        .try_read(second)
        .expect("replacement read")
        .arm(libc::EV_ADD | libc::EV_DISPATCH, key);
    peer.write_all(b"x").expect("replacement peer write");
    let source = quota::Ledger::<()>::new(1);
    let mut budget = quota::Lease::<()>::reserve_all(&source);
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
