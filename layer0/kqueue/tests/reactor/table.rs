use dope_kqueue::store::{change::Id, table::Files};

use std::{
    iter,
    num::NonZeroUsize,
    os::fd::{AsFd as _, AsRawFd as _},
};

use dope_kqueue::table::change::Batch as _;
use dope_sys::table::{
    Install,
    change::{Filter, Index},
    closed::File,
};

use crate::common::{
    Native,
    slots::{
        Slots,
        inputs::{Layout, Missing, Physical},
    },
    socket::try_pair,
};

type Table = Files<Slots>;

#[test]
fn admit_groups() {
    use dope_core::driver::life::native::Context;
    use dope_kqueue::Backend;
    use dope_sys::{
        Errno,
        engine::{Install as _, Port as _, Queue as _, admit},
        io::{
            Close as _,
            reactor::{
                Full,
                complete::Token as _,
                ready::Fault,
                submit::{Control as _, Slot},
            },
            socket::{
                Prepare as _,
                option::{Kind, Source as _, Value},
            },
        },
        table::token::Encoded,
    };
    use o3::depot::capacity::Limit;
    use std::{
        cell::Cell,
        net::{Ipv4Addr, UdpSocket},
    };

    let socket = UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).expect("datagram socket");
    let mut options = crate::common::Options {
        taken: 0,
        value: Value::new(4096),
    };
    let errno = Backend::set(socket.as_fd(), Kind::KEEP_ALIVE_IDLE, &options.value)
        .err()
        .expect("TCP option on UDP");
    let values = [const { Cell::new(0) }; 3];
    let mut owner = Native::try_new::<3>().expect("kqueue");
    let ring = &mut owner.ring;
    let handle = Backend::adopt(socket.into()).expect("adopt datagram socket");
    ring.install(Slot::ZERO, handle).expect("install");
    let [first, close, last] = [1, 2, 3].map(Encoded::<Context>::decode);
    let group = [
        Backend::nop(first),
        Backend::close(Slot::ZERO, close),
        Backend::nop(last),
    ];
    let count = Limit::<3>::fixed::<3>();
    ring.try_push(&[Backend::nop(first)]).expect("prefix");
    assert_eq!(ring.try_push(&group), Err(admit::Error::Full(Full)));
    assert_eq!(
        ring.try_reserve(count).err(),
        Some(admit::Error::Full(Full))
    );
    assert_eq!(ring.pop().expect("prefix").raw.into_parts().token, first);

    let ring = owner
        .submit(&values, &mut options, first)
        .expect("exact capacity");
    assert_eq!(options.taken, 2);
    for expected in [Ok(()), Err(errno), Err(Errno::CANCELED)] {
        let parts = ring.pop().expect("option completion").raw.into_parts();
        assert_eq!(parts.token, first);
        assert_eq!(parts.outcome.unit().expect("option result"), expected);
    }

    ring.try_push(&group).expect("exact close capacity");
    let fault = admit::Error::Rejected(Fault::Missing(Errno::BAD_DESCRIPTOR));
    let entry = Backend::close(Slot::ZERO, close);
    assert_eq!(ring.try_retire(Slot::ZERO, entry).err(), Some(fault));
    assert_eq!(ring.try_one().err(), Some(fault));
    for expected in [first, close, last] {
        let parts = ring.pop().expect("admitted control").raw.into_parts();
        assert_eq!(parts.token, expected);
        assert!(parts.outcome.is_zero());
    }
    assert_eq!(ring.try_one().err(), Some(fault));
    assert_eq!(ring.try_reserve(count).err(), Some(fault));
    assert_eq!(ring.try_push(&group), Err(fault));
    assert!(ring.pop().is_none());
    owner.ring.try_close().expect("kqueue close");
}

#[test]
fn owns_sock() {
    let mut files = Table::try_new(Layout).expect("file table must allocate");
    let slot = Physical::at::<1>();
    let (handle, mut peer) = try_pair().expect("socket pair");
    let raw = handle.as_fd().as_raw_fd();
    assert!(files.install(slot, handle).is_ok());
    assert_eq!(files.raw(slot), Some(raw));
    assert_eq!(
        peer.try_exchange(&files, slot).expect("connected peer"),
        *b"x"
    );
    assert_eq!(files.close(slot), File::Closed(Ok(())));
    assert_eq!(files.raw(slot), None);
    assert_eq!(
        files.close(slot),
        File::Missing(Missing::Vacant {
            index: slot.index()
        })
    );
    assert_eq!(
        peer.read(&mut [0]).expect("closed owner must deliver EOF"),
        0
    );
}

#[test]
fn stop_replace() {
    let slot = Physical::at::<1>();
    let (first, mut peer) = try_pair().expect("socket pair");
    {
        let mut files = Table::try_new(Layout).expect("file table must allocate");
        let raw = first.as_fd().as_raw_fd();
        assert!(files.install(slot, first).is_ok());

        let outside = Physical::at::<2>();
        for (target, error) in [
            (slot, Install::Occupied(slot.index())),
            (outside, Install::Index(outside.index())),
        ] {
            let (handle, mut rejected) = try_pair().expect("socket pair");
            assert_eq!(files.install(target, handle), Err(error));
            assert_eq!(
                rejected
                    .read(&mut [0])
                    .expect("closed owner must deliver EOF"),
                0
            );
            assert_eq!(files.raw(outside), None);
            assert_eq!(files.raw(slot), Some(raw));
            assert_eq!(
                peer.try_exchange(&files, slot).expect("connected peer"),
                *b"x"
            );
        }
    }
    assert_eq!(
        peer.read(&mut [0]).expect("closed owner must deliver EOF"),
        0
    );
}

#[test]
fn keeps_prefix() -> Result<(), &'static str> {
    for install in [false, true] {
        let mut files = Table::try_new(Layout).expect("file table must allocate");
        let slot = Physical::at::<0>();
        let (first, mut peer) = try_pair().expect("socket pair");
        if install {
            files.install(slot, first).expect("prefix owner");
        } else {
            let accepted = files
                .establish(first)
                .expect("accepted prefix must have one free row");
            assert_eq!(accepted.physical(), slot);
        }

        let (second, mut spare) = try_pair().expect("socket pair");
        let second = files
            .establish(second)
            .err()
            .ok_or("outbound rows must stay reserved")?;
        assert_eq!(files.raw(Physical::at::<1>()), None);
        assert_eq!(
            peer.try_exchange(&files, slot).expect("connected peer"),
            *b"x"
        );
        assert_eq!(files.close(slot), File::Closed(Ok(())));
        assert_eq!(
            peer.read(&mut [0]).expect("closed owner must deliver EOF"),
            0
        );
        let accepted = files
            .establish(second)
            .expect("closing the accepted row must free it");
        assert_eq!(accepted.physical(), slot);
        assert_eq!(
            spare
                .try_exchange(&files, accepted.physical())
                .expect("connected peer"),
            *b"x"
        );
        drop(files);
        assert_eq!(
            spare.read(&mut [0]).expect("closed owner must deliver EOF"),
            0
        );
    }
    Ok(())
}

#[test]
fn reject_stale() {
    let mut files = Table::try_new(Layout).expect("file table must allocate");
    let slot = Physical::at::<1>();
    let (first, mut peer) = try_pair().expect("socket pair");
    let expected = first.as_fd().as_raw_fd();
    files.install(slot, first).expect("first socket");
    let id = files
        .output::<{ libc::EVFILT_READ }>(slot)
        .expect("registered identity")
        .1
        .id();
    assert_eq!(
        files
            .try_socket(id)
            .expect("live identity")
            .as_fd()
            .as_raw_fd(),
        expected
    );

    let (second, mut next) = try_pair().expect("socket pair");
    let actual = second.as_fd().as_raw_fd();
    assert_ne!(actual, expected);
    assert_eq!(files.close(slot), File::Closed(Ok(())));
    assert_eq!(
        peer.read(&mut [0]).expect("closed owner must deliver EOF"),
        0
    );
    assert_eq!(
        files.try_socket(id).err(),
        Some(Missing::Vacant {
            index: slot.index()
        })
    );
    files.install(slot, second).expect("replacement socket");
    assert_eq!(
        files.try_socket(id).err(),
        Some(Missing::Replaced {
            index: slot.index(),
            expected,
            actual
        }),
    );
    assert_eq!(
        next.try_exchange(&files, slot).expect("connected peer"),
        *b"x"
    );
    assert_eq!(files.close(slot), File::Closed(Ok(())));
    assert_eq!(
        next.read(&mut [0]).expect("closed owner must deliver EOF"),
        0
    );
}

#[test]
fn commit_edits() {
    let mut files = Table::try_new(Layout).expect("file table");
    let first = Physical::at::<0>();
    let second = Physical::at::<1>();
    let (handle, mut peer) = try_pair().expect("socket pair");
    files.install(first, handle).expect("first owner");
    let (handle, mut next) = try_pair().expect("socket pair");
    files.install(second, handle).expect("second owner");
    for slot in [first, second] {
        files
            .output::<{ libc::EVFILT_READ }>(slot)
            .expect("read interest")
            .1
            .arm(libc::EV_ADD, NonZeroUsize::MIN);
    }
    files
        .output::<{ libc::EVFILT_WRITE }>(second)
        .expect("write interest")
        .1
        .arm(libc::EV_ADD, NonZeroUsize::MIN.saturating_add(1));
    assert_eq!(files.changes().len(), 3);

    let first_fd = files.raw(first).expect("first descriptor") as libc::uintptr_t;
    let next_fd = files.raw(second).expect("second descriptor") as libc::uintptr_t;
    let mut tail = files.edit().tail(1);
    assert_eq!(tail.as_slice().len(), 1);
    assert_eq!({ tail.as_slice()[0].filter }, libc::EVFILT_WRITE);
    tail.as_mut_slice()[0].flags |= libc::EV_RECEIPT;
    tail.as_mut_slice()[0].ident = first_fd;
    tail.as_mut_slice()[0].filter = libc::EVFILT_READ;
    tail.commit();
    assert_eq!(files.changes().len(), 2);

    let tail = files.edit().tail(1);
    assert_eq!({ tail.as_slice()[0].ident }, next_fd);
    assert_eq!({ tail.as_slice()[0].filter }, libc::EVFILT_READ);
    drop(tail);
    assert_eq!(files.changes().len(), 2);
    let tail = files.edit().tail(2);
    assert!(
        tail.as_slice()
            .iter()
            .map(|event| (event.ident, event.filter))
            .eq([(next_fd, libc::EVFILT_READ), (first_fd, libc::EVFILT_READ),])
    );
    tail.commit();
    assert!(files.changes().is_empty());
    assert_eq!(
        peer.try_exchange(&files, first).expect("connected peer"),
        *b"x"
    );
    assert_eq!(
        next.try_exchange(&files, second).expect("connected peer"),
        *b"x"
    );
}

#[test]
fn count_edits() {
    let mut files = Table::try_new(Layout).expect("file table");
    let slot = Physical::at::<1>();
    let (handle, mut peer) = try_pair().expect("socket pair");
    files.install(slot, handle).expect("owner");
    let id = files
        .output::<{ libc::EVFILT_READ }>(slot)
        .expect("read identity")
        .1
        .id();
    for _ in 0..2 {
        files
            .output::<{ libc::EVFILT_READ }>(slot)
            .expect("read")
            .1
            .arm(libc::EV_ADD, NonZeroUsize::MIN);
    }
    assert_eq!(files.changes().len(), 1);
    files
        .output::<{ libc::EVFILT_WRITE }>(slot)
        .expect("write")
        .1
        .cancel();
    assert_eq!(files.changes().len(), 2);
    files
        .output::<{ libc::EVFILT_WRITE }>(slot)
        .expect("write")
        .1
        .cancel();
    assert_eq!(files.changes().len(), 1);
    {
        let deletion = files.try_delete([(id, Filter::Read), (id, Filter::Write)].into_iter());
        assert!(
            deletion.is_ok(),
            "uncommitted deletion: {:?}",
            deletion.as_ref().err()
        );
    }
    let tail = files.edit().tail(usize::MAX);
    assert_eq!(tail.as_slice().len(), 1);
    assert_eq!({ tail.as_slice()[0].flags }, libc::EV_ADD);
    drop(tail);
    files
        .output::<{ libc::EVFILT_READ }>(slot)
        .expect("read")
        .1
        .discard();
    assert!(files.changes().is_empty());

    files
        .try_delete([(id, Filter::Read), (id, Filter::Write), (id, Filter::Read)].into_iter())
        .expect("deduplicated deletion")
        .commit();
    assert_eq!(files.changes().len(), 2);
    {
        let tail = files.edit().tail(1);
        assert_eq!(tail.as_slice().len(), 1);
    }
    assert_eq!(files.changes().len(), 2);
    files.edit().tail(0).commit();
    assert_eq!(files.changes().len(), 2);
    drop(files.edit().tail(1));
    assert_eq!(files.changes().len(), 2);
    let tail = files.edit().tail(usize::MAX);
    assert_eq!(tail.as_slice().len(), 2);
    assert_eq!({ tail.as_slice()[0].filter }, libc::EVFILT_WRITE);
    assert_eq!({ tail.as_slice()[1].filter }, libc::EVFILT_READ);
    tail.commit();
    assert!(files.changes().is_empty());
    assert_eq!(
        peer.try_exchange(&files, slot).expect("connected peer"),
        *b"x"
    );
}

#[test]
fn reject_reuse() {
    let mut files = Table::try_new(Layout).expect("file table");
    let id = Id::new(Physical::at::<1>(), 41);
    files
        .edit()
        .interest::<{ libc::EVFILT_READ }>(id)
        .expect("represented cell")
        .arm(libc::EV_ADD, NonZeroUsize::MIN);
    let error = Index::new(Physical::at::<3>().index(), Filter::Read);
    assert!(matches!(
        files.edit().try_delete([Ok(Some((id, Filter::Read))), Err(error)].into_iter()),
        Err(actual) if actual == error
    ));
    let tail = files.edit().tail(1);
    assert_eq!({ tail.as_slice()[0].flags }, libc::EV_ADD);
    drop(tail);
    files
        .edit()
        .try_delete(iter::empty())
        .expect("empty plan")
        .commit();
    assert!(files.changes().is_empty());
}

#[test]
fn drop_plan() {
    let mut files = Table::try_new(Layout).expect("file table");
    let id = Id::new(Physical::at::<1>(), 41);
    let _ = files
        .edit()
        .try_delete([Ok(Some((id, Filter::Write)))].into_iter())
        .expect("deletion plan");
    files
        .edit()
        .interest::<{ libc::EVFILT_WRITE }>(id)
        .expect("represented cell")
        .arm(libc::EV_ADD, NonZeroUsize::MIN);
    drop(files.edit().tail(1));
    files
        .edit()
        .try_delete(iter::empty())
        .expect("new plan")
        .commit();
    assert!(files.changes().is_empty());
}
